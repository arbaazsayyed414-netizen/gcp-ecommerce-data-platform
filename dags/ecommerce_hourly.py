from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

PROJECT_ID = "ecommerce-de-assessment"
REGION = "us-central1"
RAW_BUCKET = "ecommerce-de-assessment-ecommerce-dev-raw"
EXTRACTOR_JOB = "ecommerce-api-extractor"

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="ecommerce_hourly_ingestion",
    description="Hourly incremental orders extraction",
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
        job_name=EXTRACTOR_JOB,
        overrides={
            "container_overrides": [
                {
                    "env": [
                        {"name": "ENTITY", "value": "orders"},
                        {
                            "name": "WINDOW_START",
                            "value": "{{ data_interval_start.isoformat() }}",
                        },
                        {
                            "name": "WINDOW_END",
                            "value": "{{ data_interval_end.isoformat() }}",
                        },
                    ]
                }
            ]
        },
        deferrable=False,
    )

    extract_orders
