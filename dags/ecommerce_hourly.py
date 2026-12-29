import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import (
    PythonOperator,
    ShortCircuitOperator,
)
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)

from google.cloud import bigquery
from google.cloud import dataproc_v1
from google.cloud import storage


PROJECT_ID = "ecommerce-de-assessment"
REGION = "us-central1"

RAW_BUCKET = "ecommerce-de-assessment-ecommerce-dev-raw"
PROCESSED_BUCKET = (
    "ecommerce-de-assessment-ecommerce-dev-processed"
)

STAGING_TABLE = (
    f"{PROJECT_ID}.ecommerce_dev_staging.orders"
)

SPARK_SCRIPT = (
    f"gs://{RAW_BUCKET}/scripts/spark/"
    "transform_orders.py"
)

SERVICE_ACCOUNT = (
    "776352586663-compute@developer.gserviceaccount.com"
)




# Interviewer-friendly hourly pipeline logging.

HOURLY_TASK_DETAILS = {'resolve_manifest': ('Resolve immutable extraction manifest', 'Google Cloud Storage', 'Locate manifest and verify completion marker and checksum.'), 'check_nonempty_window': ('Check whether the hourly window contains data', 'Apache Airflow', 'Read manifest record count and decide whether processing is required.'), 'transform_orders_spark': ('Transform, validate and deduplicate orders', 'Dataproc Serverless / PySpark', 'Read raw API pages and write valid and quarantine Parquet.'), 'load_bigquery_staging': ('Load transformed orders into staging', 'BigQuery', 'Load Parquet into the staging table and inspect batch counts.'), 'merge_fact_orders': ('Incrementally merge curated orders', 'BigQuery', 'Filter by batch ID and execute version-aware MERGE.'), 'build_analytical_marts': ('Refresh analytical marts', 'BigQuery', 'Execute the configured analytical mart SQL.'), 'validate_data_quality': ('Validate pipeline data quality', 'BigQuery', 'Execute configured SQL assertions and fail on errors.')}


def logged_hourly_task(func):
    import functools
    import logging
    import time

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        from airflow.operators.python import get_current_context

        ctx = get_current_context()
        ti = ctx["ti"]
        task_id = ti.task_id

        purpose, service, action = HOURLY_TASK_DETAILS[task_id]

        log = logging.getLogger("airflow.task")
        started = time.monotonic()

        log.info("=" * 65)
        log.info("HOURLY ECOMMERCE PIPELINE")
        log.info("=" * 65)
        log.info("TASK ID       : %s", task_id)
        log.info("PURPOSE       : %s", purpose)
        log.info("GCP SERVICE   : %s", service)
        log.info("DAG ID        : %s", ti.dag_id)
        log.info("AIRFLOW RUN ID: %s", ctx["run_id"])
        log.info("WINDOW START  : %s", ctx["data_interval_start"])
        log.info("WINDOW END    : %s", ctx["data_interval_end"])
        log.info("ATTEMPT       : %s", ti.try_number)
        log.info("ACTION        : %s", action)

        try:
            result = func(*args, **kwargs)

            log.info("-" * 65)
            log.info("TASK STATUS   : SUCCESS")
            log.info("TASK ID       : %s", task_id)
            log.info("DURATION      : %.2f seconds",
                     time.monotonic() - started)

            if isinstance(result, dict):
                for key in (
                    "batch_id",
                    "total_records",
                    "total_pages",
                    "retry_count",
                    "manifest_object",
                    "valid_path",
                    "quarantine_path",
                ):
                    if key in result:
                        log.info("%s: %s", key, result[key])

            elif isinstance(result, bool):
                log.info("PROCESSING REQUIRED: %s", result)

            log.info("=" * 65)
            return result

        except Exception:
            log.error("TASK STATUS: FAILED")
            log.error("TASK ID: %s", task_id)
            log.error("DURATION: %.2f seconds",
                      time.monotonic() - started)
            log.exception("Task failed. See traceback below.")
            raise

    return wrapper

def safe_run_id(value):
    return re.sub(r"[^A-Za-z0-9.-]", "-", value)


def resolve_manifest(**context):

    start = context["data_interval_start"].strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    end = context["data_interval_end"].strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    run_prefix = (
        f"airflow-{safe_run_id(context['run_id'])}-"
    )

    prefix = (
        f"api/entity=orders/"
        f"window_start={start}/"
        f"window_end={end}/"
        f"run_id={run_prefix}"
    )

    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(RAW_BUCKET)

    candidates = []

    for blob in client.list_blobs(
        RAW_BUCKET,
        prefix=prefix
    ):
        if not blob.name.endswith("/manifest.json"):
            continue

        run_id = blob.name.split("/")[-2][7:]

        match = re.fullmatch(
            re.escape(run_prefix) + r"(\d+)",
            run_id
        )

        if match:
            candidates.append(
                (int(match.group(1)), blob.name)
            )

    if not candidates:
        raise RuntimeError(
            f"No manifest found for {prefix}"
        )

    _, manifest_object = max(candidates)

    manifest_bytes = bucket.blob(
        manifest_object
    ).download_as_bytes()

    manifest = json.loads(manifest_bytes)

    marker_object = manifest_object.replace(
        "manifest.json",
        "_SUCCESS"
    )

    marker = json.loads(
        bucket.blob(
            marker_object
        ).download_as_bytes()
    )

    digest = hashlib.sha256(
        manifest_bytes
    ).hexdigest()

    if marker["manifest_sha256"] != digest:
        raise RuntimeError(
            "Manifest checksum mismatch"
        )

    if manifest["status"] != "SUCCESS":
        raise RuntimeError(
            "Extractor manifest is not successful"
        )

    if not manifest.get("window_filter_enabled"):
        raise RuntimeError(
            "Logical window filtering is disabled"
        )

    if (
        manifest["window_start"] != start
        or manifest["window_end"] != end
    ):
        raise RuntimeError(
            "Manifest window does not match DAG interval"
        )

    batch_id = (
        "orders-"
        + hashlib.sha256(
            manifest_object.encode()
        ).hexdigest()[:20]
    )

    result = {
        "manifest_object": manifest_object,
        "batch_id": batch_id,
        "records": manifest[
            "total_records_including_duplicates"
        ],
    }

    print(json.dumps(result, indent=2))

    return result


def has_records(info):

    if info["records"] == 0:
        print("Empty window — no orders to process")
        return False

    return True


def submit_spark(info, **context):

    attempt = context["ti"].try_number

    batch_id = f"{info['batch_id']}-{attempt}"

    parent = (
        f"projects/{PROJECT_ID}/locations/{REGION}"
    )

    client = dataproc_v1.BatchControllerClient(
        client_options={
            "api_endpoint":
                f"{REGION}-dataproc.googleapis.com:443"
        }
    )

    batch = {
        "pyspark_batch": {
            "main_python_file_uri": SPARK_SCRIPT,
            "args": [
                f"--raw-bucket={RAW_BUCKET}",
                f"--processed-bucket={PROCESSED_BUCKET}",
                (
                    "--manifest-object="
                    + info["manifest_object"]
                ),
                f"--batch-id={batch_id}",
            ],
        },
        "runtime_config": {
            "version": "2.2",
        },
        "environment_config": {
            "execution_config": {
                "service_account": SERVICE_ACCOUNT,
                "ttl": {"seconds": 14400},
            },
        },
    }

    operation = client.create_batch(
        request={
            "parent": parent,
            "batch": batch,
            "batch_id": batch_id,
        }
    )

    print(f"Dataproc batch: {batch_id}")

    result = operation.result(timeout=3600)

    print(f"Dataproc state: {result.state}")

    return batch_id


def load_staging(batch_id):

    client = bigquery.Client(
        project=PROJECT_ID
    )

    dataset = client.get_dataset(
        f"{PROJECT_ID}.ecommerce_dev_staging"
    )

    uri = (
        f"gs://{PROCESSED_BUCKET}/"
        f"orders/batch_id={batch_id}/"
        "valid/*.parquet"
    )

    job_id = (
        "load_" + batch_id.replace("-", "_")
    )

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_APPEND
        ),
    )

    try:
        job = client.get_job(
            job_id,
            location=dataset.location,
        )

        print(f"Reusing BigQuery load job {job_id}")

    except Exception as exc:

        from google.api_core.exceptions import NotFound

        if not isinstance(exc, NotFound):
            raise

        job = client.load_table_from_uri(
            uri,
            STAGING_TABLE,
            job_config=config,
            job_id=job_id,
            location=dataset.location,
        )

    job.result()

    print(f"Loaded batch {batch_id}")


def execute_sql(filename, batch_id=None):

    storage_client = storage.Client(
        project=PROJECT_ID
    )

    sql = storage_client.bucket(
        RAW_BUCKET
    ).blob(
        f"scripts/sql/{filename}"
    ).download_as_text()

    client = bigquery.Client(
        project=PROJECT_ID
    )

    dataset = client.get_dataset(
        f"{PROJECT_ID}.ecommerce_dev_staging"
    )

    config = bigquery.QueryJobConfig()

    if batch_id is not None:

        config.query_parameters = [
            bigquery.ScalarQueryParameter(
                "batch_id",
                "STRING",
                batch_id,
            )
        ]

    job = client.query(
        sql,
        job_config=config,
        location=dataset.location,
    )

    job.result()

    print(
        f"Completed {filename}; "
        f"BigQuery job={job.job_id}"
    )


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


with DAG(
    dag_id="ecommerce_hourly_ingestion",
    description=(
        "Hourly orders: API to Spark to BigQuery marts"
    ),
    start_date=datetime(
        2026, 10, 28, tzinfo=timezone.utc
    ),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    user_defined_macros={
        "safe_run_id": safe_run_id,
    },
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
                    "--entity",
                    "orders",
                    "--start",
                    "{{ data_interval_start.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                    "--end",
                    "{{ data_interval_end.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                    "--run-id",
                    "airflow-{{ safe_run_id(run_id) }}-{{ ti.try_number }}",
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

    manifest = PythonOperator(
        task_id="resolve_manifest",
        python_callable=logged_hourly_task(resolve_manifest),
    )

    nonempty = ShortCircuitOperator(
        task_id="check_nonempty_window",
        python_callable=logged_hourly_task(has_records),
        op_kwargs={
            "info": manifest.output,
        },
    )

    spark = PythonOperator(
        task_id="transform_orders_spark",
        python_callable=logged_hourly_task(submit_spark),
        op_kwargs={
            "info": manifest.output,
        },
        execution_timeout=timedelta(hours=1),
    )

    staging = PythonOperator(
        task_id="load_bigquery_staging",
        python_callable=logged_hourly_task(load_staging),
        op_kwargs={
            "batch_id": spark.output,
        },
    )

    merge = PythonOperator(
        task_id="merge_fact_orders",
        python_callable=logged_hourly_task(execute_sql),
        op_kwargs={
            "filename": "04_merge_fact_orders.sql",
            "batch_id": spark.output,
        },
    )

    marts = PythonOperator(
        task_id="build_analytical_marts",
        python_callable=logged_hourly_task(execute_sql),
        op_kwargs={
            "filename": "01_build_marts.sql",
        },
    )

    quality = PythonOperator(
        task_id="validate_data_quality",
        python_callable=logged_hourly_task(execute_sql),
        op_kwargs={
            "filename": "04_marts_quality.sql",
        },
    )

    (
        extract_orders
        >> manifest
        >> nonempty
        >> spark
        >> staging
        >> merge
        >> marts
        >> quality
    )
