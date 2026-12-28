from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)

PROJECT_ID = "ecommerce-de-assessment"
REGION = "us-central1"

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="ecommerce_hourly_ingestion",
    description="Hourly incremental order extraction",
    start_date=datetime(2026, 12, 27),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ecommerce", "gcp", "hourly"],
) as dag:

    extract_orders = CloudRunExecuteJobOperator(
        task_id="extract_orders",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="ecommerce-api-extractor",
        overrides={
            "container_overrides": [{
                "args": [
                    "--entity", "orders",
                    "--start",
                    "{{ data_interval_start.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                    "--end",
                    "{{ data_interval_end.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                ],
                "env": [
                    {
                        "name": "WINDOW_START_PARAM",
                        "value": "start_time",
                    },
                    {
                        "name": "WINDOW_END_PARAM",
                        "value": "end_time",
                    },
                ],
            }]
        },
        deferrable=False,
    )
