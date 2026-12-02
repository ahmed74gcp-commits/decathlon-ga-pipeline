from datetime import datetime

from airflow.sdk import dag, task

PROJECT = "project-d3292b1a-64bf-4af0-8b3"
SA = "sa-airflow@project-d3292b1a-64bf-4af0-8b3.iam.gserviceaccount.com"


@dag(
    dag_id="smoke_bq_identity",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["decathlon", "smoke"],
)
def smoke_bq_identity():
    @task
    def whoami():
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

        hook = BigQueryHook(impersonation_chain=SA, location="US")
        client = hook.get_client(project_id=PROJECT, location="US")
        sql = (
            "SELECT SESSION_USER() AS who, "
            f"(SELECT COUNT(*) FROM `{PROJECT}.silver_ga.events`) AS silver_rows"
        )
        rows = [dict(r) for r in client.query(sql).result()]
        print("RESULT:", rows)

    whoami()


smoke_bq_identity()