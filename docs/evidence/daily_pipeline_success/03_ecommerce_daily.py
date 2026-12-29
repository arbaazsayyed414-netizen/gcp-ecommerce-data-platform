import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)

from google.cloud import bigquery
from google.cloud import dataproc_v1
from google.cloud import storage


PROJECT = "ecommerce-de-assessment"
REGION = "us-central1"

RAW = f"{PROJECT}-ecommerce-dev-raw"
PROCESSED = f"{PROJECT}-ecommerce-dev-processed"

STAGING = f"{PROJECT}.ecommerce_dev_staging.items_silver_load"
FACT = f"{PROJECT}.ecommerce_dev_curated.fact_order_items"

SERVICE_ACCOUNT = (
    "776352586663-compute@developer.gserviceaccount.com"
)



import logging
import time
from functools import wraps

pipeline_logger = logging.getLogger("ecommerce.pipeline")

TASK_DOCUMENTATION = {
    "generate_source_files":
        ("01", "GENERATE SOURCE FILES",
         "Create daily files and publish an atomic manifest.",
         "Cloud Run Jobs + Cloud Storage"),
    "validate_manifest":
        ("02", "VALIDATE SOURCE MANIFEST",
         "Verify file availability, sizes, checksums and completion marker.",
         "Cloud Storage"),
    "transform_items_spark":
        ("03", "TRANSFORM ITEMS USING SPARK",
         "Validate, transform, deduplicate and quarantine raw item records.",
         "Dataproc Serverless + Cloud Storage"),
    "load_bigquery_staging":
        ("04", "LOAD BIGQUERY STAGING",
         "Load processed Parquet records into staging idempotently.",
         "BigQuery + Cloud Storage"),
    "merge_fact_items":
        ("05", "MERGE FACT ITEMS",
         "Incrementally upsert item records without duplicates.",
         "BigQuery"),
    "refresh_marts":
        ("06", "REFRESH ANALYTICAL MARTS",
         "Refresh business-ready analytical tables.",
         "BigQuery"),
    "run_data_quality":
        ("07", "RUN DATA QUALITY CHECKS",
         "Validate uniqueness, completeness and analytical consistency.",
         "BigQuery"),
    "publish_pipeline_metrics":
        ("08", "PUBLISH PIPELINE METRICS",
         "Publish execution metrics for observability.",
         "Airflow + BigQuery")
}


def log_pipeline_task(task_id):
    number, title, objective, services = TASK_DOCUMENTATION[task_id]

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            started = time.monotonic()
            context = kwargs.get("context", kwargs)

            pipeline_logger.info("=" * 65)
            pipeline_logger.info("TASK %s | %s", number, title)
            pipeline_logger.info("OBJECTIVE: %s", objective)
            pipeline_logger.info("GCP SERVICES: %s", services)
            pipeline_logger.info(
                "BUSINESS DATE: %s",
                context.get("data_interval_start", "Not provided")
            )
            pipeline_logger.info(
                "AIRFLOW RUN ID: %s",
                context.get("run_id", "Not provided")
            )
            pipeline_logger.info("STATUS: STARTED")
            pipeline_logger.info("=" * 65)

            try:
                result = func(*args, **kwargs)

                pipeline_logger.info("-" * 65)

                if isinstance(result, dict):
                    for key, value in result.items():
                        pipeline_logger.info(
                            "OUTPUT | %s = %s", key, value
                        )
                elif result is not None:
                    pipeline_logger.info("OUTPUT: %s", result)

                pipeline_logger.info(
                    "TASK %s | %s", number, title
                )
                pipeline_logger.info("STATUS: SUCCESS")
                pipeline_logger.info(
                    "DURATION: %.2f seconds",
                    time.monotonic() - started
                )
                pipeline_logger.info(
                    "RESULT: Task completed successfully."
                )
                pipeline_logger.info("=" * 65)

                return result

            except Exception as exc:
                pipeline_logger.error("=" * 65)
                pipeline_logger.error(
                    "TASK %s | %s", number, title
                )
                pipeline_logger.error("STATUS: FAILED")
                pipeline_logger.error(
                    "ERROR TYPE: %s", type(exc).__name__
                )
                pipeline_logger.error(
                    "ERROR MESSAGE: %s", str(exc)
                )
                pipeline_logger.error(
                    "ACTION: Investigate the error below. "
                    "Airflow retry policy will apply."
                )
                pipeline_logger.error(
                    "DURATION: %.2f seconds",
                    time.monotonic() - started
                )
                pipeline_logger.error("=" * 65)
                raise

        return wrapper
    return decorator

def get_run_date(context):
    return context["data_interval_start"].strftime("%Y-%m-%d")


def get_batch_id(context):
    run_id = context["run_id"]
    digest = hashlib.sha256(run_id.encode()).hexdigest()[:20]
    return f"items-{digest}"


@log_pipeline_task("validate_manifest")
def validate_manifest(**context):

    run_date = get_run_date(context)

    prefix = (
        f"source_files/scenario=daily/"
        f"run_date={run_date}"
    )

    client = storage.Client(project=PROJECT)
    bucket = client.bucket(RAW)

    manifest_blob = bucket.blob(f"{prefix}/manifest.json")
    marker_blob = bucket.blob(f"{prefix}/_SUCCESS")

    if not marker_blob.exists():
        raise RuntimeError(
            f"Missing completion marker: {prefix}/_SUCCESS"
        )

    if not manifest_blob.exists():
        raise RuntimeError(
            f"Missing manifest: {prefix}/manifest.json"
        )

    manifest_bytes = manifest_blob.download_as_bytes()
    manifest = json.loads(manifest_bytes)

    marker_bytes = marker_blob.download_as_bytes()

    if marker_bytes.strip():
        marker = json.loads(marker_bytes)

        expected_hash = marker.get("manifest_sha256")

        if expected_hash:
            actual_hash = hashlib.sha256(
                manifest_bytes
            ).hexdigest()

            if expected_hash != actual_hash:
                raise RuntimeError(
                    "Manifest checksum mismatch"
                )
    else:
        # Existing generator may publish an empty completion marker.
        # Individual file checksums are still verified below.
        print("Completion marker exists but contains no checksum")

    if manifest["run_date"] != run_date:
        raise RuntimeError("Incorrect manifest logical date")

    if manifest["scenario"] != "daily":
        raise RuntimeError("Incorrect manifest scenario")

    required_files = {
        "items.csv",
        "customers.csv",
        "fx_rates.csv",
    }

    entries = {
        entry["name"]: entry
        for entry in manifest["files"]
    }

    missing = required_files - set(entries)

    if missing:
        raise RuntimeError(
            f"Missing required files: {missing}"
        )

    for filename, entry in entries.items():

        blob = bucket.blob(f"{prefix}/{filename}")

        if not blob.exists():
            raise RuntimeError(f"Missing file: {filename}")

        payload = blob.download_as_bytes()

        if len(payload) != entry["bytes"]:
            raise RuntimeError(
                f"Size mismatch: {filename}"
            )

        actual_hash = hashlib.sha256(payload).hexdigest()

        if actual_hash != entry["sha256"]:
            raise RuntimeError(
                f"Checksum mismatch: {filename}"
            )

        print(
            f"Verified {filename}: "
            f"{len(payload)} bytes"
        )

    result = {
        "run_date": run_date,
        "batch_id": get_batch_id(context),
        "input_path": f"gs://{RAW}/{prefix}",
        "manifest_records": entries[
            "items.csv"
        ]["rows_before_fault_injection"],
    }

    print("Manifest validation successful")
    print(json.dumps(result, indent=2))

    return result


@log_pipeline_task("transform_items_spark")
def transform_items(**context):

    ti = context["ti"]

    info = ti.xcom_pull(
        task_ids="validate_manifest"
    )

    run_date = info["run_date"]
    batch_id = info["batch_id"]

    attempt = ti.try_number

    base_path = (
        f"gs://{PROCESSED}/items/"
        f"run_date={run_date}/"
        f"batch_id={batch_id}/"
        f"attempt={attempt}"
    )

    valid_path = f"{base_path}/valid"
    quarantine_path = f"{base_path}/quarantine"

    spark_batch_id = (
        f"{batch_id}-a{attempt}"
    )

    client = dataproc_v1.BatchControllerClient(
        client_options={
            "api_endpoint": f"{REGION}-dataproc.googleapis.com"
        }
    )

    request = dataproc_v1.CreateBatchRequest(
        parent=f'projects/{PROJECT}/locations/{REGION}',


        batch_id=spark_batch_id,
        batch=dataproc_v1.Batch(
            pyspark_batch=dataproc_v1.PySparkBatch(
                main_python_file_uri=(
                    f"gs://{RAW}/scripts/spark/"
                    "transform_files.py"
                ),
                args=[
                    "--run-date",
                    run_date,
                    "--input-path",
                    info["input_path"],
                    "--output-path",
                    valid_path,
                    "--quarantine-path",
                    quarantine_path,
                ],
            ),
            runtime_config=dataproc_v1.RuntimeConfig(
                version="2.2"
            ),
            environment_config=dataproc_v1.EnvironmentConfig(
                execution_config=dataproc_v1.ExecutionConfig(
                    service_account=SERVICE_ACCOUNT,
                    ttl=timedelta(hours=4),
                )
            ),
        ),
    )

    print("Submitting Spark batch:", spark_batch_id)
    print("Input:", info["input_path"])
    print("Valid:", valid_path)
    print("Quarantine:", quarantine_path)

    operation = client.create_batch(request=request)

    result = operation.result(timeout=3600)

    print("Spark completed:", result.name)

    return {
        **info,
        "spark_batch_id": spark_batch_id,
        "valid_path": valid_path,
        "quarantine_path": quarantine_path,
    }


@log_pipeline_task("load_bigquery_staging")
def load_bigquery_staging(**context):

    info = context["ti"].xcom_pull(
        task_ids="transform_items_spark"
    )

    batch_id = info["batch_id"]

    client = bigquery.Client(project=PROJECT)

    target = client.get_table(STAGING)

    # Existing staging schema, excluding the added batch_id.
    # Explicit schema avoids inference inconsistencies.
    source_schema = [
        field
        for field in target.schema
        if field.name != "batch_id"
    ]

    temp_name = re.sub(
        r"[^A-Za-z0-9_]",
        "_",
        batch_id
    )

    temp_table = (
        f"{PROJECT}.ecommerce_dev_staging."
        f"items_load_{temp_name}"
    )

    parquet_uri = f"{info['valid_path']}/*.parquet"

    print("Loading:", parquet_uri)
    print("Temporary table:", temp_table)

    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=source_schema,
    )

    load_job = client.load_table_from_uri(
        parquet_uri,
        temp_table,
        job_config=load_config,
        location=REGION,
    )

    load_job.result()

    print("Parquet rows loaded:", load_job.output_rows)

    # Limit temporary-table lifetime.
    temp = client.get_table(temp_table)
    temp.expires = datetime.now(
        timezone.utc
    ) + timedelta(days=2)

    client.update_table(temp, ["expires"])

    columns = [field.name for field in source_schema]

    quoted_columns = ", ".join(
        f"`{name}`" for name in columns
    )

    sql = f"""
    INSERT INTO `{STAGING}` (
        {quoted_columns},
        batch_id
    )
    SELECT
        {quoted_columns},
        @batch_id
    FROM `{temp_table}`
    WHERE NOT EXISTS (
        SELECT 1
        FROM `{STAGING}`
        WHERE batch_id = @batch_id
    )
    """

    query_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_id",
                "STRING",
                batch_id,
            )
        ]
    )

    job = client.query(
        sql,
        job_config=query_config,
        location=REGION,
    )

    job.result()

    print("New staging rows:", job.num_dml_affected_rows)

    check = client.query(
        f"""
        SELECT
          COUNT(*) AS records,
          COUNT(DISTINCT CONCAT(
              order_id, '-', item_id
          )) AS unique_items
        FROM `{STAGING}`
        WHERE batch_id = @batch_id
        """,
        job_config=query_config,
        location=REGION,
    )

    rows = list(check.result())

    records = rows[0].records
    unique_items = rows[0].unique_items

    if records != unique_items:
        raise RuntimeError(
            "Duplicate items detected in staging"
        )

    result = {
        **info,
        "staging_records": records,
        "unique_items": unique_items,
    }

    print("Staging validation:", result)

    return result


def execute_sql(filename, batch_id=None):

    storage_client = storage.Client(project=PROJECT)

    sql = (
        storage_client.bucket(RAW)
        .blob(f"scripts/sql/{filename}")
        .download_as_text()
    )

    client = bigquery.Client(project=PROJECT)

    parameters = []

    if batch_id:
        parameters.append(
            bigquery.ScalarQueryParameter(
                "batch_id",
                "STRING",
                batch_id,
            )
        )

    config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    job = client.query(
        sql,
        job_config=config,
        location=REGION,
    )

    job.result()

    print("Completed SQL:", filename)
    print("Job ID:", job.job_id)
    print(
        "Affected rows:",
        job.num_dml_affected_rows
    )

    return job.job_id


@log_pipeline_task("merge_fact_items")
def merge_fact_items(**context):

    info = context["ti"].xcom_pull(
        task_ids="load_bigquery_staging"
    )

    execute_sql(
        "02_merge_fact_items.sql",
        info["batch_id"],
    )

    return info


@log_pipeline_task("refresh_marts")
def refresh_marts():

    execute_sql("01_build_marts.sql")


@log_pipeline_task("run_data_quality")
def run_data_quality():

    execute_sql("01_fact_items_quality.sql")

    execute_sql("04_marts_quality.sql")

    print("Daily quality checks passed")


@log_pipeline_task("publish_pipeline_metrics")
def publish_metrics(**context):

    info = context["ti"].xcom_pull(
        task_ids="load_bigquery_staging"
    )

    print("=" * 60)
    print("DAILY PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 60)

    print(json.dumps({
        "dag_id": context["dag"].dag_id,
        "airflow_run_id": context["run_id"],
        "logical_date": info["run_date"],
        "batch_id": info["batch_id"],
        "spark_batch_id": info["spark_batch_id"],
        "manifest_records": info["manifest_records"],
        "staging_records": info["staging_records"],
        "unique_items": info["unique_items"],
        "quarantine_path": info["quarantine_path"],
        "status": "SUCCESS",
    }, indent=2))


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


with DAG(
    dag_id="ecommerce_daily_ingestion",
    description="Daily ecommerce file ingestion and Spark processing",
    default_args=default_args,
    start_date=datetime(2026, 12, 27, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "daily", "gcp"],
) as dag:

    generate = CloudRunExecuteJobOperator(
        task_id="generate_source_files",
        project_id=PROJECT,
        region=REGION,
        job_name="ecommerce-file-generator",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--run-date={{ data_interval_start.strftime('%Y-%m-%d') }}",
                        "--scenario=daily",
                        f"--source-bucket={RAW}",
                        f"--target-bucket={RAW}",
                    ]
                }
            ]
        },
    )

    validate = PythonOperator(
        task_id="validate_manifest",
        python_callable=validate_manifest,
    )

    transform = PythonOperator(
        task_id="transform_items_spark",
        python_callable=transform_items,
        execution_timeout=timedelta(minutes=70),
    )

    load = PythonOperator(
        task_id="load_bigquery_staging",
        python_callable=load_bigquery_staging,
    )

    merge = PythonOperator(
        task_id="merge_fact_items",
        python_callable=merge_fact_items,
    )

    marts = PythonOperator(
        task_id="refresh_marts",
        python_callable=refresh_marts,
    )

    quality = PythonOperator(
        task_id="run_data_quality",
        python_callable=run_data_quality,
    )

    metrics = PythonOperator(
        task_id="publish_pipeline_metrics",
        python_callable=publish_metrics,
    )

    (
        generate
        >> validate
        >> transform
        >> load
        >> merge
        >> marts
        >> quality
        >> metrics
    )
