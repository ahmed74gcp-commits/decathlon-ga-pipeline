# Architecture and design decisions

This document explains how the pipeline is laid out and why each choice was made. For a quick overview, see the [README](../README.md).

## 1. Resources

### BigQuery (multi-region `US`)

| Dataset | Purpose |
|---|---|
| `raw_ga` | Daily GA360 session shards `ga_sessions_YYYYMMDD`, copied unchanged from the public sample |
| `silver_ga` | Event-level `events`, quarantine table `events_rejected`, and `events_dataflow` (output of the Beam job, kept apart so it can be reconciled against `events`) |
| `gold_ga` | KPI tables `daily_kpis` and `daily_kpis_by_channel_device`, plus the view `v_daily_kpis_compare` |
| `ops_ga` | `load_audit`, `dq_results`, the stored procedures, and the `clean_dim` function |

### Cloud Storage (`us-central1`)

| Bucket suffix | Purpose |
|---|---|
| `-landing` | Raw history exported as Avro, one folder per day. Object versioning is on |
| `-dead-letter` | Rejected and duplicate records from the Beam job, as JSON lines |
| `-export` | Parquet exports of silver and gold, Hive-style `event_date=YYYY-MM-DD/` folders |
| `-dataflow-tmp` | Dataflow staging and temporary files |

### Identities

| Identity | Used for | Access it needs |
|---|---|---|
| `sa-airflow` | Everything the DAG does: BigQuery jobs and Parquet exports | Writer on `raw_ga`, `silver_ga`, `gold_ga`, `ops_ga`; permission to run BigQuery jobs in the project; object admin on the export bucket |
| `sa-dataflow-worker` | The Dataflow workers | Writer on `silver_ga`, plus the Dataflow worker role and bucket access for landing, dead-letter and temp |
| A human user | Running Airflow locally (impersonating `sa-airflow`) and launching Dataflow jobs (which run as `sa-dataflow-worker`) | Service Account Token Creator on `sa-airflow` and on `sa-dataflow-worker` |

`sa-airflow` also holds Service Account User on `sa-dataflow-worker`, so it is allowed to start jobs that run as the worker account.

**No key files.** Locally, Airflow mounts the developer's application default credentials read-only and every BigQuery task impersonates `sa-airflow`. BigQuery therefore sees jobs as `sa-airflow`, which `smoke_bq_identity` proves by running `SELECT SESSION_USER()`. On Cloud Composer the environment's own service account would play the same role, so the DAG code would not change.

## 2. Data flow

1. **Arrival.** A day's raw shard lands in `raw_ga` (here, copied from the public sample to simulate a delivery).
2. **Silver.** `sp_load_silver(date)` flattens each session's nested hits into one row per hit, derives clean dimensions, validates, deduplicates and quarantines bad rows.
3. **Gold.** `sp_load_gold(date)` aggregates the day's silver rows into the two KPI tables.
4. **Quality.** `sp_run_dq(date)` records eight checks and fails the task if any fail.
5. **Export.** Silver and gold for the day are written to the export bucket as Parquet.

A second path exists for history: raw is exported to Avro in the landing bucket, and `dataflow/ga_to_silver.py` rebuilds silver from it in `silver_ga.events_dataflow`.

## 3. Key design decisions

### Replace the day, don't append

Every load deletes its date's rows and inserts the new ones inside one multi-statement transaction. If anything fails, the transaction rolls back and the previous state stays. This makes reruns and retries safe without needing `MERGE` and a business key. The trade-off is that the whole day's partition is rewritten each time, which is cheap for a daily batch and would be reconsidered for very large partitions or true change-data-capture.

### Deterministic event key and in-load deduplication

`event_id` is an MD5 of `fullVisitorId`, `visitId` and `hitNumber`. Silver keeps the first row per `event_id` (`QUALIFY ROW_NUMBER() ... = 1`). The audit row records how many duplicates were dropped, so deduplication is visible and not silent.

### Fail closed

If silver has no rows for the date, `sp_load_gold` writes a `FAILED` audit row and raises an error. It does not write zeros, because a zero looks like a valid day to a dashboard.

### Audit as an append-only log

`load_audit` gets a new row for every attempt, including failures. That is the right shape for a log, but it means consumers must read the latest status per `run_date` and `layer`, not count rows. See [data_quality.md](data_quality.md) for the query.

### Partitioning and clustering

| Table | Partition | Cluster | Reason |
|---|---|---|---|
| `silver_ga.events` | `event_date` | `event_type, country, device_category` | Daily loads and day filters prune to one partition; the clustered columns are the common filters |
| `gold_ga.daily_kpis` | `event_date` | none | One row per day, so clustering adds nothing |
| `gold_ga.daily_kpis_by_channel_device` | `event_date` | `channel_grouping, device_category` | Dashboards slice by these |
| `ops_ga.load_audit`, `dq_results`, `events_rejected` | the run date | none | Cheap lookups for one day |

### Avro for landing, Parquet for exports

Raw sessions contain nested and repeated records, and Avro keeps that structure with a schema, which suits a landing zone that feeds a processing job. Parquet is columnar and compressed, which suits analytical exports. For one day of raw data, the Parquet export was 1.56 MiB against 10.28 MiB as Avro in a test.

### One revenue definition, documented

Silver's `transaction_revenue_usd` is the hit-level revenue as GA records it. It excludes tax and shipping, which have their own columns. A transaction id can repeat on several revenue hits in one session, so summing hits can differ slightly from GA's session total. Over the week of 2017-04-01 to 04-07, 209 sessions matched exactly, and 7 sessions differed by a combined 48.00 and were classified as explained by repeated transaction ids. No difference was left unexplained. The investigation is in `sql/04_revenue_investigation.sql`, and the definition is stored in the column description (`sql/05_column_descriptions.sql`).

### Two implementations of silver on purpose

The Beam job applies the same rules as the SQL procedure so that the two outputs can be compared. The comparison found a real difference (scenario C6) and a schema mismatch (scenario C7), both fixed. Beam does not apply the `DATE_MISMATCH` rule, because that rule needs the shard's date as context.

### Orchestration choices

- **`catchup=True` with a bounded `end_date`.** The seven catch-up runs are created automatically and cannot run away into years of history.
- **`max_active_runs=1`.** Runs go one at a time, which keeps warehouse load predictable.
- **One helper builds every BigQuery task**, so settings such as retries, impersonation, location and `durable=False` are applied consistently.
- **`durable=False`.** With the default, a cleared task can reuse an earlier successful BigQuery job instead of running a new one. That is wrong for tasks whose purpose is to be re-executed (scenario C5).
- **Delete before export.** The day's export folder is cleared first, so a rerun that produces fewer files cannot leave an old file behind.

## 4. Cost controls

- Raw shards are small (a one-day dry run scanned about 15.9 MB), and all loads filter by partition.
- A billing budget with alert thresholds is configured on the project.
- Airflow runs locally, so there is no always-on orchestration cost.

## 5. What would change at production scale

- Template project, dataset and bucket names; manage infrastructure with Terraform.
- Run Airflow on Cloud Composer and load connections from Secret Manager.
- Consider `MERGE` or partition overwrite from a staging table for very large days.
- Add alerting (DQ failure, retries used, late arrival) and a latest-status view for dashboards.
- Add a streaming path (Pub/Sub into Dataflow into BigQuery) if intraday freshness were needed.
