from datetime import datetime, timedelta, timezone

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.gcs import GCSDeleteObjectsOperator
from airflow.sdk import DAG

PROJECT = "project-d3292b1a-64bf-4af0-8b3"
SA = "sa-airflow@project-d3292b1a-64bf-4af0-8b3.iam.gserviceaccount.com"
EXPORT_BUCKET = PROJECT + "-export"

default_args = {
    "owner": "mudassir",
    "gcp_conn_id": "google_cloud_default",
    "impersonation_chain": SA,
    "project_id": PROJECT,
    "location": "US",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
}


def bq_sql(task_id: str, sql: str) -> BigQueryInsertJobOperator:
    """One BigQuery SQL job; every BigQuery task in this DAG is built through here."""
    return BigQueryInsertJobOperator(
        task_id=task_id,
        configuration={"query": {"query": sql, "useLegacySql": False}},
        durable=False,  # idempotent SQL: a clear or retry must submit a fresh job
    
    )


def export_parquet(name: str, table: str, folder: str):
    """Idempotent day export: delete the day's folder, then write fresh Parquet files."""
    clear = GCSDeleteObjectsOperator(
        task_id="clear_" + name + "_export",
        bucket_name=EXPORT_BUCKET,
        prefix=folder + "/event_date={{ ds }}/",
    )
    export = bq_sql(
        "export_" + name,
        "EXPORT DATA OPTIONS (uri='gs://" + EXPORT_BUCKET + "/" + folder
        + "/event_date={{ ds }}/part-*.parquet', format='PARQUET') AS "
        "SELECT * EXCEPT (event_date) FROM `" + PROJECT + "." + table + "` "
        "WHERE event_date = DATE '{{ ds }}'",
    )
    clear >> export
    return clear, export


with DAG(
    dag_id="decathlon_ga_daily",
    description="GA360 sample: arrival simulation, silver, gold, DQ, Parquet exports (idempotent per day)",
    schedule="0 1 * * *",
    start_date=datetime(2017, 6, 1, tzinfo=timezone.utc),
    end_date=datetime(2017, 6, 8, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["decathlon", "ga"],
) as dag:

    arrive_raw_shard = bq_sql(
        "arrive_raw_shard",
        "CREATE OR REPLACE TABLE `" + PROJECT + ".raw_ga.ga_sessions_{{ ds_nodash }}` AS "
        "SELECT * FROM `bigquery-public-data.google_analytics_sample.ga_sessions_{{ ds_nodash }}`",
    )

    load_silver = bq_sql(
        "load_silver",
        "CALL `" + PROJECT + ".ops_ga.sp_load_silver`(DATE '{{ ds }}')",
    )

    load_gold = bq_sql(
        "load_gold",
        "CALL `" + PROJECT + ".ops_ga.sp_load_gold`(DATE '{{ ds }}')",
    )

    run_dq = bq_sql(
        "run_dq",
        "CALL `" + PROJECT + ".ops_ga.sp_run_dq`(DATE '{{ ds }}')",
    )

    clear_silver, export_silver = export_parquet("silver", "silver_ga.events", "silver/events")
    clear_gold, export_gold = export_parquet("gold", "gold_ga.daily_kpis", "gold/daily_kpis")

    arrive_raw_shard >> load_silver >> load_gold >> run_dq
    run_dq >> [clear_silver, clear_gold]