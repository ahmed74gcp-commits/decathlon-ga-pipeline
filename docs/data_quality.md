# Data quality, audit and reconciliation

Quality is checked in three places: during the load (validation and quarantine), after the load (`sp_run_dq`), and across implementations (SQL silver versus Beam silver).

## 1. Validation during the silver load

`sp_load_silver` tags each incoming hit with a reject reason in a staging table. Valid rows go to `silver_ga.events`; invalid rows go to `silver_ga.events_rejected` with the reason, so nothing disappears silently.

| Reject reason | Rule |
|---|---|
| `NULL_SESSION_KEY` | `fullVisitorId` or `visitId` is missing |
| `NULL_HIT_NUMBER` | The hit has no hit number |
| `BAD_DATE` | The session date does not parse as `YYYYMMDD` |
| `DATE_MISMATCH` | The session date differs from the shard being loaded |
| `UNKNOWN_EVENT_TYPE` | The hit type is not one of PAGE, EVENT, TRANSACTION, ITEM, SOCIAL, APPVIEW, EXCEPTION |
| `NEGATIVE_REVENUE` | The hit's transaction revenue is below zero |

Dimension cleaning uses one shared function, `ops_ga.clean_dim`, which turns empty values, `(not set)` and `not available in demo dataset` into `Unknown`.

Duplicates are removed by keeping one row per `event_id`; the count is stored in the audit row.

## 2. The audit table

`ops_ga.load_audit` gets one row per load attempt:

| Column | Meaning |
|---|---|
| `run_id` | Unique id of the attempt |
| `pipeline`, `layer`, `target_table` | What was loaded (`silver` or `gold`) |
| `run_date` | The business date |
| `source_rows`, `rejected_rows`, `duplicate_rows`, `loaded_rows` | Counts. For gold, `loaded_rows` is the total over both gold tables for the day |
| `status` | `SUCCESS`, `MISMATCH` (staged rows did not equal source rows) or `FAILED` |
| `started_at`, `ended_at` | Timing |

The table is append-only, so a day that was rerun has several rows. To get the current state of each day and layer:

```sql
SELECT run_date, layer, status, source_rows, rejected_rows, duplicate_rows, loaded_rows, started_at
FROM `<PROJECT_ID>.ops_ga.load_audit`
WHERE run_date BETWEEN '2017-06-01' AND '2017-06-07'
QUALIFY ROW_NUMBER() OVER (PARTITION BY run_date, layer ORDER BY started_at DESC) = 1
ORDER BY run_date, layer;
```

An older `FAILED` row followed by a `SUCCESS` row is normal: it is the history of a repaired day, not a current problem.

## 3. The eight DQ checks

`sp_run_dq(date)` writes one row per check to `ops_ga.dq_results` and raises an error if any check fails. In Airflow, that turns `run_dq` red.

| # | Check | Layer | Dimension | Passes when | Typical failure it catches |
|---|---|---|---|---|---|
| 1 | `row_count_vs_raw` | silver | Reconciliation | Silver row count equals the number of hits in the raw shard | Missing day, partial load, injected duplicates |
| 2 | `unique_event_id` | silver | Uniqueness | No repeated `event_id` | Duplicate rows |
| 3 | `not_null_keys` | silver | Completeness | `event_id`, `session_id`, `event_date` never null | Broken key logic |
| 4 | `no_negative_revenue` | silver | Validity | No revenue below zero | Bad source values that escaped validation |
| 5 | `known_ecommerce_action` | silver | Validity | Action is one of the known values | New or unexpected action codes |
| 6 | `sessions_vs_silver` | gold | Reconciliation | Gold sessions equal distinct sessions in silver | Gold built from a stale or partial silver |
| 7 | `revenue_vs_silver` | gold | Reconciliation | Gold revenue equals silver revenue | Aggregation or rounding drift |
| 8 | `gold_not_older_than_silver` | gold | Freshness | Gold `load_ts` is at or after silver's | Silver reloaded but gold not rebuilt |

To see what failed on a day:

```sql
SELECT layer, check_name, dimension, expected, actual, status, checked_at
FROM `<PROJECT_ID>.ops_ga.dq_results`
WHERE run_date = '2017-05-31' AND status = 'FAIL'
ORDER BY checked_at DESC;
```

**What the checks do not catch.** Uniqueness, completeness and validity checks pass vacuously on an empty table, so a missing day is caught only by the reconciliation checks (1, 6 and 7) and by freshness. This is why the checks are designed as a set, and why gold refuses to run on an empty silver day. See scenarios C1 and C2.

## 4. Revenue reconciliation

Silver revenue is hit-level; GA also provides a session-level total. They are compared with a classifier in `sql/03_silver_checks.sql`:

| Status | Meaning |
|---|---|
| `MATCH` | Session totals are equal |
| `EXPLAINED_REPEATED_TXN_ID` | They differ, and the session has more revenue hits than distinct transaction ids |
| `UNEXPLAINED_DIFF`, `UNEXPLAINED_ONE_SIDED` | They differ with no known reason; these are the ones to investigate |

For the week of 2017-04-01 to 2017-04-07: 209 sessions matched, 7 were explained by repeated transaction ids (a combined difference of 48.00), and none were unexplained.

## 5. Cross-implementation reconciliation

The Beam job's output (`silver_ga.events_dataflow`) was compared with SQL silver across all 61 history days. Row counts matched. Ten rows differed in one field, a product price on a half-cent boundary, caused by different rounding behaviour (scenario C6). After the fix the outputs reconciled.

## 6. Ideas to extend

- A latest-status view over `load_audit` for dashboards.
- Alerts when a DQ check fails or a task needed retries.
- Row-level null-rate and distribution checks for key dimensions.
- A schema-drift check that compares the raw shard's columns with the expected set before loading.
