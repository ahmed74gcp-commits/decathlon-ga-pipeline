# Runbook

Practical steps for operating the pipeline. Commands assume you are in the `airflow/` folder for `docker compose` and have `bq` and `gcloud` configured for the project. Replace `<PROJECT_ID>` with your project id.

## 1. Daily health check

1. **Airflow:** open the Grid view of `decathlon_ga_daily`. All task cells for yesterday should be green.
2. **Audit:** confirm each layer's latest attempt succeeded.

```sql
SELECT run_date, layer, status, source_rows, rejected_rows, duplicate_rows, loaded_rows, started_at
FROM `<PROJECT_ID>.ops_ga.load_audit`
WHERE run_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
QUALIFY ROW_NUMBER() OVER (PARTITION BY run_date, layer ORDER BY started_at DESC) = 1
ORDER BY run_date DESC, layer;
```

3. **Quality:** list any failed checks.

```sql
SELECT run_date, layer, check_name, expected, actual
FROM `<PROJECT_ID>.ops_ga.dq_results`
WHERE status = 'FAIL'
ORDER BY run_date DESC, checked_at DESC;
```

4. **Exports:** the day's folder exists and has recent files.

```bash
gcloud storage ls -l gs://<PROJECT_ID>-export/gold/daily_kpis/event_date=YYYY-MM-DD/
gcloud storage ls -l gs://<PROJECT_ID>-export/silver/events/event_date=YYYY-MM-DD/
```

Do not trust a green task on its own. Confirm the outcome (rows in the audit table, files in the bucket).

## 2. A task failed: triage

| Failed task | Look at | Likely cause and fix |
|---|---|---|
| `arrive_raw_shard` | Task log | Source shard missing or permission error on the source dataset. Check the shard name for the date and the service account's access |
| `load_silver` | Task log, then `silver_ga.events_rejected` for the date | Procedure error, or raw shard missing. Fix the cause, then clear the task (section 3) |
| `load_gold` | `load_audit` for a `FAILED` row | Usually silver is empty for the date. Gold fails closed by design. Rerun silver first |
| `run_dq` | `dq_results` where `status = 'FAIL'` | A real data problem: see the check name in [data_quality.md](data_quality.md) and scenarios C1 and C2 |
| `clear_*_export` or `export_*` | Task log, bucket IAM | Permission on the export bucket, or a bad path. Check that `sa-airflow` has object admin on the bucket |

Retries are configured (two, with exponential backoff), so a task that shows a retry and then succeeded still deserves a look at its first attempt's log.

## 3. Rerun one day

Clearing a task resets it and everything after it. Runs are stamped 01:00 UTC on their date, so the **end date must be the day after** the one you want:

```bash
docker compose exec airflow-scheduler airflow tasks clear decathlon_ga_daily \
  --task-regex load_silver --start-date 2017-06-01 --end-date 2017-06-02 --downstream --yes
```

This reruns silver, gold, DQ and both exports for 2017-06-01. Use `--task-regex load_gold` to start from gold instead, or `--task-regex export` to redo only the export tasks (it matches both the `clear_*_export` and `export_*` tasks, so the day's folder is deleted before it is rewritten).

Check the result:

```bash
docker compose exec airflow-scheduler airflow tasks states-for-dag-run decathlon_ga_daily scheduled__2017-06-01T01:00:00+00:00
```

All tasks should be `success`, with the rerun tasks showing recent start times. Then check the audit table for a new `SUCCESS` row and the export folder for new file timestamps.

## 4. Reprocess a range after a logic change

1. Deploy the changed procedure (run the updated `sql/` file).
2. Clear from the first affected task for the whole range, with the end date one day after the last date:

```bash
docker compose exec airflow-scheduler airflow tasks clear decathlon_ga_daily \
  --task-regex load_silver --start-date 2017-06-01 --end-date 2017-06-08 --downstream --yes
```

3. Runs execute one at a time (`max_active_runs=1`). For each day, expect a new audit row, a passing DQ run and rewritten export files.
4. Because every load replaces its own day, reprocessing cannot create duplicates. If the range is large, clear it in batches and check the first batch before continuing.

**Why this works.** The BigQuery tasks use `durable=False`, so a cleared task always submits a new job. With the operator's default, a cleared task can reuse an earlier successful job and skip the work (scenario C5).

## 5. Recover a bad day in the warehouse only

If silver or gold for a day is wrong and the raw shard is intact, run the procedures directly in order:

```sql
CALL `<PROJECT_ID>.ops_ga.sp_load_silver`(DATE '2017-05-30');
CALL `<PROJECT_ID>.ops_ga.sp_load_gold`(DATE '2017-05-30');
CALL `<PROJECT_ID>.ops_ga.sp_run_dq`(DATE '2017-05-30');
```

Then re-export (section 3 with `--task-regex export`), because the Parquet files are not updated by a direct procedure call.

## 6. Recover an overwritten or deleted object

The landing bucket has object versioning on. List the versions and copy an older generation back:

```bash
gcloud storage ls --all-versions gs://<PROJECT_ID>-landing/path/to/object
gcloud storage cp "gs://<PROJECT_ID>-landing/path/to/object#<GENERATION>" gs://<PROJECT_ID>-landing/path/to/object
```

Consider a lifecycle rule that keeps a limited number of noncurrent versions so storage does not grow without bound. The export bucket does not have versioning, but its contents can be regenerated from BigQuery.

## 7. Operating Airflow locally

| Task | Command |
|---|---|
| Start | `docker compose up -d` |
| Stop, keep data | `docker compose down` |
| Stop and delete the metadata database | `docker compose down -v` |
| List DAGs | `docker compose exec airflow-scheduler airflow dags list` |
| Parse errors | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| Force a re-parse after editing a DAG | `docker compose exec airflow-dag-processor airflow dags reserialize` |
| Syntax check before Airflow sees a file | `python -m py_compile dags/decathlon_ga_daily.py` |
| Verify identity and access | Trigger `smoke_bq_identity` and read the task log; it prints the BigQuery session user |

A new DAG file can take a few minutes to appear on its own; `reserialize` shows it immediately.

## 8. Cost and housekeeping

- Check the Billing budget alert; keep it in place for the life of the project.
- `docker compose down` when you are not using Airflow.
- Raw shards and silver tables are small, but clean up scratch tables created for experiments.

## 9. Teardown

When the project is finished:

```bash
docker compose down -v
bq rm -r -f -d <PROJECT_ID>:raw_ga
bq rm -r -f -d <PROJECT_ID>:silver_ga
bq rm -r -f -d <PROJECT_ID>:gold_ga
bq rm -r -f -d <PROJECT_ID>:ops_ga
gcloud storage rm -r gs://<PROJECT_ID>-landing gs://<PROJECT_ID>-dead-letter gs://<PROJECT_ID>-export gs://<PROJECT_ID>-dataflow-tmp
gcloud iam service-accounts delete sa-airflow@<PROJECT_ID>.iam.gserviceaccount.com
gcloud iam service-accounts delete sa-dataflow-worker@<PROJECT_ID>.iam.gserviceaccount.com
```

These commands delete data permanently. Check the project id and that everything you want to keep is in git first. To stop all billing, close the billing link or the whole project.
