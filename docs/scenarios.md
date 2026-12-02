# Failure scenarios tested

Each scenario was created or encountered on purpose, diagnosed from evidence, fixed, and verified. They are written as incident notes: what happened, why, how it was fixed, and what to keep.

| ID | Scenario | Detected by |
|---|---|---|
| C1 | Duplicates in silver | DQ: uniqueness and row-count reconciliation |
| C2 | A missing day | Gold fail-closed guard, DQ reconciliation and freshness |
| C3 | Schema drift in a source column | Insert type error, SAFE_CAST pattern |
| C4 | Overwritten object in a versioned bucket | Version listing |
| C5 | Cleared Airflow task silently skipped its BigQuery job | Missing files, BigQuery job history, task log |
| C6 | Beam and SQL silver differed on 10 rows | Row-level reconciliation |
| C7 | Dataflow load failed on schema mode | Dataflow job error at the BigQuery load step |

---

## C1. Duplicates in silver (2017-05-31)

**What happened.** 100 duplicate rows were injected into silver for one day.

**Detection.** DQ failed on `unique_event_id` (100 duplicates) and `row_count_vs_raw` (+100). Revenue and sessions still matched, so only the uniqueness and reconciliation checks catch this kind of problem.

**Fix.** Rerun in order: the idempotent `sp_load_silver`, then `sp_load_gold` (the freshness check forces this, because gold must not be older than silver), then `sp_run_dq`.

**Keep.** Check duplicates and totals separately, because one can pass while the other fails. Idempotent loads make the fix a rerun and not a manual repair.

---

## C2. Missing day (2017-05-30)

**What happened.** Silver was deleted for one day.

**Detection.** `sp_load_gold` refused to run and wrote a `FAILED` audit row, so gold failed closed and no zeros were written. DQ failed four checks (row count vs raw, sessions, revenue, freshness). Uniqueness, not-null and validity passed, because they pass vacuously on empty data.

**Fix.** Rerun silver, gold and DQ in order.

**Keep.** Completeness problems show up in reconciliation and freshness checks, not in checks that only inspect the rows that exist. Fail closed: a zero looks like a real day.

---

## C3. Schema drift (scratch tables)

**What happened.** A source column changed from INT to STRING, and a plain `INSERT` failed on the type mismatch. A new column was also added at the source.

**Fix and pattern.** Use `SAFE_CAST` to load good rows and quarantine bad rows with a reason code. Add new columns with `ALTER TABLE`. Explicit column lists keep loads working when columns are added, whereas a positional `INSERT ... SELECT *` would break.

**Keep.** Decide in advance which changes are safe (added nullable columns), which need review (type changes), and where rejected rows go, so a drift becomes a quarantine and an alert, not an outage.

---

## C4. Overwritten object in a versioned bucket

**What happened.** The landing bucket has object versioning on. A drill wrote the same test object several times under a `drill/` prefix, then listed its versions.

**Result.** Three versions of the object were listed, so any earlier generation can be restored by copying it by generation number (see the runbook, section 6).

**Keep.** Versioning protects against overwrites and deletes, but noncurrent versions cost storage. Pair it with a lifecycle rule that limits how many are kept. Exports are not versioned because they can be regenerated from BigQuery.

---

## C5. A cleared Airflow task silently skipped its BigQuery job

**What happened.** After adding the Parquet export tasks, the June export folders were missing for all seven days, even though Airflow showed the export tasks as successful on a second pass.

**Evidence.**

- The bucket held no June folders, and the April and May folders were intact, so the delete step had not removed anything it should not have.
- BigQuery's job history showed no new `EXPORT DATA` jobs after the rerun, although Airflow had run fourteen export tasks.
- The log of the second attempt of `export_gold` contained "Job already completed successfully, skipping resubmission" and named the job from the first pass. The attempt took four seconds.

**Cause.** In this Airflow version (3.3.1) with Google provider 22.3.0, `BigQueryInsertJobOperator` stores the BigQuery job id in the task state store (`durable=True` is the default). When a task is cleared or retried, it reuses a job that already succeeded and submits nothing. The delete tasks have no such behaviour, so each day's folder was emptied and then never rewritten. The same mechanism had made an earlier rerun of `load_gold` a no-op: it took four seconds and wrote no audit row.

**Fix.** The helper that builds every BigQuery task now sets `durable=False`, because all of these statements are idempotent and a clear is meant to re-execute them. The June exports were rewritten in the meantime with a BigQuery script.

**Verification.**

1. The stored procedure was run by hand once more: a new `SUCCESS` audit row appeared and the row counts did not change.
2. `load_gold` was cleared with downstream tasks for one day: a new audit row, a new job id in the `export_gold` log (no "skipping" line), and a rewritten Parquet file whose timestamp came right after the export job.
3. The remaining six days were cleared; each got a new audit row, and the last day's gold file carried a fresh timestamp.

**Keep.**

- A green task proves that a task ran, not that the data exists. Verify the outcome: rows in the audit table, objects in the bucket.
- Recovery and reprocessing want opposite behaviours. For jobs that are not idempotent, reusing a finished job after a crash prevents double writes. For idempotent jobs that you deliberately reprocess, you need a fresh execution.
- Idempotent writes are what make the second choice safe.
- Backlog: add a task that fails if a day's export folder is empty.

---

## C6. Beam and SQL differed on 10 rows

**What happened.** The Beam job and the SQL procedure were compared across all 61 days (588,069 rows). 588,059 rows were identical. 10 differed in one field only, `products.price_usd` for one SKU: SQL gave 9.49 and Beam gave 9.50.

**Cause.** A half-cent case. The SQL path rounds the binary floating-point quotient, while the Beam code had used exact decimal arithmetic, and on a half-cent value the two round differently.

**Fix.** The Beam `usd()` function now mirrors the SQL behaviour: it takes the decimal value of the float quotient and rounds half-up. The outputs reconciled afterwards.

**Keep.** When the same rule exists in two engines, reconcile them row by row. Money should use exact decimals everywhere; moving both paths to exact arithmetic is on the backlog.

---

## C7. Dataflow load failed on schema mode

**What happened.** The first full Dataflow run read, flattened and deduplicated the data correctly, then failed only at the BigQuery load step.

**Cause.** The target table had been created with `CREATE TABLE ... LIKE` the silver table, which copies column modes. Its `REQUIRED` columns conflicted with the Beam job's schema, where every field is `NULLABLE`.

**Fix.** Recreate the table with `CREATE TABLE AS SELECT` (all columns nullable), partitioned by `event_date` and clustered by `event_type, country, device_category`, then rerun. The rerun loaded 588,069 rows over 61 days, and the dead-letter output was empty.

**Keep.** Treat the schema mode as part of the contract between a pipeline and its target. An empty dead-letter output is useful evidence that no records were dropped.
