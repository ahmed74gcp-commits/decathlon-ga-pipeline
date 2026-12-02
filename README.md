# GA360 Daily Analytics Pipeline on Google Cloud

A medallion-style (raw → silver → gold) analytics pipeline on **BigQuery**, orchestrated by **Apache Airflow**, with a **Beam / Dataflow** batch path, audited idempotent loads, SQL data-quality checks and **Parquet exports** to Cloud Storage.

It rebuilds a common web-analytics pattern end to end: a daily raw Google Analytics export is validated and flattened into an event-level silver table, aggregated into KPI gold tables, checked, and exported for downstream consumers. It runs on the public **GA360 sample dataset**, so anyone can reproduce it.

> **Scope note.** This is a hands-on engineering project built on public sample data, not a production system. What it does and does not cover is listed honestly in [Scope and limitations](#scope-and-limitations).

---

## Architecture

```mermaid
flowchart LR
    PUB["Public GA360 sample<br/>ga_sessions_*"] -->|"arrive_raw_shard"| RAW["raw_ga<br/>daily shards"]
    RAW -->|"sp_load_silver"| SIL["silver_ga.events<br/>+ events_rejected"]
    SIL -->|"sp_load_gold"| GLD["gold_ga<br/>daily_kpis<br/>daily_kpis_by_channel_device"]
    GLD -->|"sp_run_dq"| DQ["ops_ga.dq_results"]
    SIL -->|"EXPORT DATA"| EXP[("GCS export bucket<br/>Parquet, event_date=...")]
    GLD -->|"EXPORT DATA"| EXP
    RAW -.->|"history, Avro"| LAND[("GCS landing bucket<br/>Avro, versioned")]
    LAND -.->|"Beam on Dataflow"| SDF["silver_ga.events_dataflow"]
    AF["Airflow 3.3.1<br/>local Docker"] -.->|"orchestrates the daily path"| RAW
```

Solid arrows are the daily path run by Airflow. Dotted arrows are the history path: raw is exported to Avro in the landing bucket, and a Beam batch job rebuilds silver from it so the two implementations can be reconciled.

### Tech stack

| Area | Technology |
|---|---|
| Warehouse | BigQuery (partitioned and clustered tables, stored procedures, scripting, multi-statement transactions) |
| Orchestration | Apache Airflow 3.3.1 (CeleryExecutor via Docker Compose), Google provider 22.3.0 |
| Batch processing | Apache Beam 2.78.0 on Dataflow (Python) |
| Storage | Cloud Storage: landing (Avro, versioning on), dead-letter, export (Parquet), Dataflow temp |
| Security | Service accounts per workload, service-account impersonation (no key files), least-privilege dataset and bucket roles |
| Quality and audit | Audit table, 8 SQL data-quality checks, rejected-row quarantine, dead-letter output |
| Source control | Git, public GitHub repository |

---

## Data layers

| Layer | Object | Grain | Notes |
|---|---|---|---|
| Raw | `raw_ga.ga_sessions_YYYYMMDD` | One session per row, hits nested | Copied unchanged from the public sample; one shard per day |
| Silver | `silver_ga.events` | One hit (event) per row | 31 columns; partitioned by `event_date`, clustered by `event_type, country, device_category`; `event_id` is an MD5 of visitor, visit and hit number |
| Silver | `silver_ga.events_rejected` | One rejected hit | Reason codes such as `NULL_SESSION_KEY`, `BAD_DATE`, `UNKNOWN_EVENT_TYPE`, `NEGATIVE_REVENUE` |
| Gold | `gold_ga.daily_kpis` | One row per day | Sessions, visitors, pageviews, funnel counts, orders, revenue, tax, shipping, AOV, conversion rate |
| Gold | `gold_ga.daily_kpis_by_channel_device` | One row per day, channel and device | Same measures; clustered by channel and device |
| Gold | `gold_ga.v_daily_kpis_compare` | View | Day vs 7 days ago and vs 1 month ago |
| Ops | `ops_ga.load_audit` | One row per load attempt | Append-only; status `SUCCESS`, `MISMATCH` or `FAILED` |
| Ops | `ops_ga.dq_results` | One row per check per run | Eight checks, `PASS` or `FAIL` |

Details and design reasoning are in [docs/architecture.md](docs/architecture.md).

---

## Orchestration

DAG `decathlon_ga_daily` runs once a day at 01:00 UTC. Every task is idempotent for its date, so a retry or a manual clear is safe.

```mermaid
flowchart LR
    A["arrive_raw_shard"] --> B["load_silver"] --> C["load_gold"] --> D["run_dq"]
    D --> E1["clear_silver_export"] --> F1["export_silver"]
    D --> E2["clear_gold_export"] --> F2["export_gold"]
```

| Task | What it does |
|---|---|
| `arrive_raw_shard` | Copies the day's public shard into `raw_ga` with `CREATE OR REPLACE TABLE` (simulates a daily arrival) |
| `load_silver` | `CALL ops_ga.sp_load_silver(date)`: flatten, validate, deduplicate, quarantine, replace the day in one transaction, write an audit row |
| `load_gold` | `CALL ops_ga.sp_load_gold(date)`: refuses to run if silver is empty, otherwise replaces the day in both gold tables in one transaction |
| `run_dq` | `CALL ops_ga.sp_run_dq(date)`: records eight checks and raises an error if any fail, so the task turns red |
| `clear_*_export` | Deletes the day's Parquet folder so a rerun cannot leave stale files behind |
| `export_*` | `EXPORT DATA` to `gs://<export-bucket>/{silver/events,gold/daily_kpis}/event_date=YYYY-MM-DD/` |

Operational settings: `retries=2` with exponential backoff, a 30-minute execution timeout, `max_active_runs=1`, bounded catch-up (2017-06-01 to 2017-06-07), and `durable=False` on the BigQuery tasks. That last setting matters: see [scenario C5](docs/scenarios.md).

---

## Reliability and data quality

- **Idempotent by design.** Each load deletes and re-inserts its own day inside one BigQuery transaction. Running a day twice gives the same rows.
- **Audit trail.** Every load attempt writes a row to `ops_ga.load_audit` with source, rejected, duplicate and loaded counts.
- **Fail closed.** Gold aborts and records a `FAILED` audit row if silver has no rows for the day. It never writes zeros.
- **Quarantine, not silent drops.** Invalid hits go to `events_rejected` (SQL path) or to dead-letter files (Beam path).
- **Eight DQ checks** cover reconciliation, uniqueness, completeness, validity and freshness. See [docs/data_quality.md](docs/data_quality.md).
- **Two implementations, reconciled.** The same silver rules exist in SQL and in Beam, and the outputs were compared row by row.

---

## Verified results

| Check | Result |
|---|---|
| Raw history | 61 daily shards (2017-04-01 to 2017-05-31), 132,497 sessions |
| Silver, history | 588,069 hit-level rows over 61 days, no duplicates; raw and silver hit counts matched on every day |
| Silver after the DAG's seven runs | 68 days, 654,941 rows |
| Gold | `daily_kpis` has one row per day; `daily_kpis_by_channel_device` has about 17 to 21 rows per day in the June sample |
| Data quality | 8 of 8 checks passed on all 61 history days; `run_dq` succeeded on each of the 7 DAG-driven days |
| Beam on Dataflow | 588,069 rows over 61 days, dead-letter output empty; reconciled against SQL silver after a rounding fix |
| Exports | Parquet in Hive-style `event_date=` folders: silver 2 files per day, gold 1 file per day |
| Reruns | A cleared day re-executed end to end: new audit row, fresh BigQuery jobs, rewritten files, row counts unchanged |

---

## Failure scenarios tested

Each was injected on purpose and recovered by rerunning idempotent steps. Write-ups are in [docs/scenarios.md](docs/scenarios.md).

| ID | Scenario | Outcome |
|---|---|---|
| C1 | 100 duplicate rows injected into silver | Caught by uniqueness and row-count checks; fixed by rerunning silver, gold and DQ |
| C2 | A day's silver deleted | Gold refused to run; four DQ checks failed; fixed by rerunning in order |
| C3 | Source column type changed from INT to STRING | Naive insert failed; `SAFE_CAST` plus quarantine pattern |
| C4 | Recovery drill on the versioned landing bucket | Three versions of the test object listed; older generations available to restore |
| C5 | Cleared Airflow task skipped its BigQuery job | Root cause found in task logs; fixed with `durable=False`; rerun verified |
| C6 | Beam and SQL differed on 10 rows | Half-cent rounding difference; Beam changed to mirror SQL |
| C7 | Dataflow load failed on schema mode mismatch | `REQUIRED` vs `NULLABLE` columns; table recreated with nullable columns |

---

## Repository structure

```
.
├── README.md
├── airflow/
│   ├── docker-compose.yaml       # Airflow 3.3.1 local stack (Celery, Postgres, Redis)
│   └── .gitignore                # keeps .env, logs, config, plugins out of git
├── dags/
│   ├── decathlon_ga_daily.py     # the daily pipeline DAG
│   └── smoke_bq_identity.py      # checks that impersonation reaches BigQuery as sa-airflow
├── dataflow/
│   ├── ga_to_silver.py           # Beam batch job: Avro (GCS) to silver events (BigQuery)
│   └── requirements.txt
├── sql/
│   ├── 01_ddl.sql                # silver, rejected, audit tables and the clean_dim function
│   ├── 02_sp_load_silver.sql
│   ├── 03_silver_checks.sql
│   ├── 04_revenue_investigation.sql
│   ├── 05_column_descriptions.sql
│   ├── 06_gold_ddl.sql
│   ├── 07_sp_load_gold.sql
│   ├── 08_gold_views.sql
│   ├── 09_gold_checks.sql
│   ├── 10_dq_framework.sql
│   └── 11_backfill.sql           # seeds raw history and replays silver, gold and DQ
└── docs/
    ├── architecture.md
    ├── data_quality.md
    ├── runbook.md
    └── scenarios.md
```

---

## Running it

**Prerequisites:** a Google Cloud project with billing, the `gcloud` and `bq` CLIs, Docker Desktop, and Python (the Beam job was developed with Beam 2.78.0 on Python 3.14).

### 1. Build the Google Cloud side

1. Enable the BigQuery, Dataflow, Compute Engine, IAM and IAM Service Account Credentials APIs.
2. Create four BigQuery datasets in the `US` multi-region: `raw_ga`, `silver_ga`, `gold_ga`, `ops_ga`.
3. Create four buckets in `us-central1` named `<project>-landing` (turn versioning on), `<project>-dead-letter`, `<project>-export` and `<project>-dataflow-tmp`.
4. Create two service accounts: `sa-airflow` (orchestration) and `sa-dataflow-worker` (Dataflow workers). Grant them only what [docs/architecture.md](docs/architecture.md) lists.
5. In every file under `sql/` and in `dags/`, replace the project id `project-d3292b1a-64bf-4af0-8b3` with your own.
6. Run the definition files `sql/01`, `02`, `05`, `06`, `07`, `08` and `10` in that order (`03`, `04` and `09` are checks and investigations to run once data is loaded), then `sql/11_backfill.sql` to load the raw history and replay silver, gold and DQ for April and May 2017. Its optional blocks also export raw to Avro and create the Beam target table.

### 2. Start Airflow locally

```bash
cd airflow
# .env (never committed) needs: AIRFLOW_UID, FERNET_KEY, GCP_ADC_FILE (path to your application default credentials file)
docker compose up airflow-init
docker compose up -d
```

Open http://localhost:8080 (the compose file's default login is `airflow` / `airflow`; fine for a local-only stack). Then create the connection the Google hooks expect, with no key material, so credentials come from your mounted application default credentials and the DAG impersonates `sa-airflow`:

```bash
docker compose exec airflow-apiserver airflow connections add google_cloud_default --conn-type google_cloud_platform
```

Your own user needs the Service Account Token Creator role on `sa-airflow`. Un-pause `decathlon_ga_daily`; with `catchup=True` it creates the seven runs from 2017-06-01.

### 3. Run the Beam job (optional)

Local test with the DirectRunner:

```bash
python -m venv .venv && .venv\Scripts\activate      # use source .venv/bin/activate on macOS or Linux
pip install -r dataflow/requirements.txt
python dataflow/ga_to_silver.py --input <path-to-one-day-of-avro> --dead_letter <local-prefix> --local_output out/
```

For Dataflow, point `--input` at the exported Avro files (for example `gs://<project>-landing/history/*/*/*.avro`; match your export's file names) and pass `--runner DataflowRunner --project <id> --region us-central1 --temp_location gs://<project>-dataflow-tmp/tmp --service_account_email sa-dataflow-worker@<project>.iam.gserviceaccount.com` together with `--input`, `--dead_letter` and `--output_table`. Operations (reruns, reprocessing, recovery) are in [docs/runbook.md](docs/runbook.md).

---

## Scope and limitations

**Not covered, on purpose or for lack of time:**

- **Batch only.** The Beam job is a batch job over Avro files. There is no Pub/Sub or streaming path.
- **Airflow runs locally**, not on Cloud Composer. The DAG uses standard Google provider operators, but it has not been run on Composer.
- **Sample data.** Roughly 6,000 to 12,000 hits a day, not millions. Partitioning, clustering and cost behaviour at production volume are untested.
- **The project id is hard-coded** in SQL and DAG files; there is no templating or Terraform yet.
- **Only `daily_kpis` and the silver table are exported** to Parquet; the channel and device gold table is not.
- **No automated tests or CI** beyond the SQL data-quality checks.

**Known weakness:** the gold success audit row is written after the transaction commits, so a crash between the two would leave loaded data without an audit row. Reruns would fix it, but it is not handled automatically.

## Backlog

- Parameterise the project id and dataset names; manage infrastructure with Terraform.
- Add a post-export check that the expected objects exist (an Airflow task that fails if a day's folder is empty).
- Add a view that returns the latest audit status per day and layer.
- Add alerts on DQ failures and on tasks that needed retries.
- Add unit tests for the Beam transforms and a CI workflow.
- Use exact decimal arithmetic for money in both SQL and Beam.
- Run the DAG on Cloud Composer.
