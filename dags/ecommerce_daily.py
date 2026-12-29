import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.date_time import DateTimeSensor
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


TASK_DOCUMENTATION.update({
    "transform_customers_spark": (
        "03B",
        "TRANSFORM CUSTOMER DATA",
        "Validate customer schema, deduplicate and quarantine invalid records.",
        "Dataproc Serverless + Cloud Storage",
    ),
    "load_customers_staging": (
        "04B",
        "LOAD CUSTOMER STAGING",
        "Load typed customer Parquet records into BigQuery idempotently.",
        "Cloud Storage + BigQuery",
    ),
    "merge_dim_customers": (
        "05B",
        "MERGE CUSTOMER SCD TYPE 2",
        "Preserve customer history and prevent stale updates and duplicate versions.",
        "BigQuery",
    ),
})


def log_pipeline_task(task_id):
    number, title, objective, services = TASK_DOCUMENTATION[task_id]

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            started = time.monotonic()
            from airflow.operators.python import get_current_context

            context = get_current_context()
            ti = context["ti"]

            pipeline_logger.info("=" * 65)
            pipeline_logger.info("TASK %s | %s", number, title)
            pipeline_logger.info("OBJECTIVE: %s", objective)
            pipeline_logger.info("GCP SERVICES: %s", services)
            pipeline_logger.info(
                "BUSINESS DATE: %s",
                context["data_interval_start"].strftime("%Y-%m-%d")
            )
            pipeline_logger.info(
                "AIRFLOW RUN ID: %s",
                context["run_id"]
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

        if filename == "customers.csv":
            import csv
            import io

            reader = csv.reader(
                io.StringIO(payload.decode("utf-8-sig"))
            )

            header = next(reader, None)

            if not header:
                raise RuntimeError(
                    "Customer CSV is missing its header"
                )

            customer_source_rows = sum(
                1 for row in reader if row
            )

            print(
                "CUSTOMER SOURCE DATA ROWS:",
                customer_source_rows
            )

        print(
            f"Verified {filename}: "
            f"{len(payload)} bytes"
        )

    result = {
        "run_date": run_date,
        "batch_id": get_batch_id(context),
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "input_path": f"gs://{RAW}/{prefix}",
        "customer_source_rows": customer_source_rows,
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

    # Keep all Spark outputs isolated by Airflow attempt.
    # A retry must never overwrite a previous attempt.
    fx_output_path = (
        valid_path.rsplit("/", 1)[0]
        + "/fx_rates"
    )

    print("FX Parquet output:", fx_output_path)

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
                    "--fx-output-path",
                    fx_output_path,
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
        "fx_output_path": fx_output_path,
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
    try:
        execute_sql("01_fact_items_quality.sql")
        execute_sql("02_dimensions_quality.sql")
        execute_sql("03_fact_orders_quality.sql")
        execute_sql("04_marts_quality.sql")
        print("Daily quality checks passed")
    except Exception:
        pipeline_logger.exception("DATA_QUALITY_FAILURE")
        raise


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





def publish_partition_status(**context):

    run_date = (
        context["data_interval_start"]
        .date()
        .isoformat()
    )

    run_id = context["run_id"]

    prefix = (
        f"source_files/scenario=daily/"
        f"run_date={run_date}"
    )

    storage_client = storage.Client(project=PROJECT)
    bucket = storage_client.bucket(RAW)

    manifest_blob = bucket.blob(
        f"{prefix}/manifest.json"
    )

    final_blob = bucket.blob(
        f"{prefix}/_FINAL"
    )

    if not manifest_blob.exists():
        raise RuntimeError(
            "Cannot publish without a manifest"
        )

    manifest_bytes = (
        manifest_blob.download_as_bytes()
    )

    manifest_hash = hashlib.sha256(
        manifest_bytes
    ).hexdigest()

    status = "PROVISIONAL"

    if final_blob.exists():

        final_marker = json.loads(
            final_blob.download_as_bytes()
        )

        if final_marker.get("run_date") != run_date:
            raise RuntimeError(
                "Final marker date mismatch"
            )

        validated = context["ti"].xcom_pull(
            task_ids="validate_manifest"
        )

        if (
            final_marker.get("status") == "FINAL"
            and final_marker.get("manifest_sha256")
            == manifest_hash
            and validated
            and validated.get("manifest_sha256")
            == manifest_hash
        ):
            status = "FINAL"
        else:
            print(
                "Stale final marker: "
                "current manifest changed"
            )

    client = bigquery.Client(project=PROJECT)

    sql = """
    MERGE `ecommerce-de-assessment.ecommerce_dev_operations.partition_status` T
    USING (
        SELECT
            'order_items' AS dataset_name,
            @partition_date AS partition_date,
            COUNT(*) AS row_count
        FROM
            `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items`
        WHERE last_logical_date = @partition_date
    ) S
    ON T.dataset_name = S.dataset_name
    AND T.partition_date = S.partition_date

    WHEN MATCHED THEN
        UPDATE SET
            status = @status,
            last_refresh_time = CURRENT_TIMESTAMP(),
            row_count = S.row_count,
            data_quality = 'PASSED',
            pipeline_run_id = @run_id

    WHEN NOT MATCHED THEN
        INSERT (
            dataset_name,
            partition_date,
            status,
            last_refresh_time,
            row_count,
            data_quality,
            pipeline_run_id
        )
        VALUES (
            S.dataset_name,
            S.partition_date,
            @status,
            CURRENT_TIMESTAMP(),
            S.row_count,
            'PASSED',
            @run_id
        )
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "partition_date",
                "DATE",
                run_date
            ),
            bigquery.ScalarQueryParameter(
                "run_id",
                "STRING",
                run_id
            ),
            bigquery.ScalarQueryParameter(
                "status",
                "STRING",
                status
            ),
        ]
    )

    job = client.query(
        sql,
        job_config=job_config,
        location=REGION
    )

    job.result()

    print(
        f"Partition publication completed: "
        f"date={run_date}, "
        f"status={status}, "
        f"run_id={run_id}, "
        f"job_id={job.job_id}"
    )


def finalize_partition_marker(**context):

    run_date = (
        context["data_interval_start"]
        .date()
        .isoformat()
    )

    cutoff = (
        datetime.fromisoformat(run_date)
        .replace(tzinfo=timezone.utc)
        + timedelta(days=1, hours=8)
    )

    if datetime.now(timezone.utc) < cutoff:
        raise RuntimeError(
            "Finality cutoff has not been reached"
        )

    validated = context["ti"].xcom_pull(
        task_ids="validate_manifest"
    )

    if not validated:
        raise RuntimeError(
            "Missing validated manifest metadata"
        )

    expected_hash = validated["manifest_sha256"]

    prefix = (
        f"source_files/scenario=daily/"
        f"run_date={run_date}"
    )

    client = storage.Client(project=PROJECT)
    bucket = client.bucket(RAW)

    manifest_blob = bucket.blob(
        f"{prefix}/manifest.json"
    )

    success_blob = bucket.blob(
        f"{prefix}/_SUCCESS"
    )

    final_blob = bucket.blob(
        f"{prefix}/_FINAL"
    )

    if not manifest_blob.exists():
        raise RuntimeError("Manifest missing")

    if not success_blob.exists():
        raise RuntimeError("SUCCESS marker missing")

    current_hash = hashlib.sha256(
        manifest_blob.download_as_bytes()
    ).hexdigest()

    if current_hash != expected_hash:
        raise RuntimeError(
            "Manifest changed after processing. "
            "Reprocessing is required."
        )

    success_bytes = (
        success_blob.download_as_bytes()
    )

    if success_bytes.strip():

        success_marker = json.loads(
            success_bytes
        )

        if (
            success_marker.get("manifest_sha256")
            != current_hash
        ):
            raise RuntimeError(
                "SUCCESS marker checksum mismatch"
            )

    else:

        # Empty SUCCESS markers are supported
        # by the existing manifest validator.
        # Finality still requires the previously
        # validated manifest hash to match.
        print(
            "Empty SUCCESS marker accepted "
            "using validated manifest checksum"
        )

    if final_blob.exists():

        existing = json.loads(
            final_blob.download_as_bytes()
        )

        if (
            existing.get("status") == "FINAL"
            and existing.get("manifest_sha256")
            == current_hash
            and existing.get("run_date")
            == run_date
        ):
            print("Matching FINAL marker already exists")
            return

        generation = int(final_blob.generation)

    else:
        generation = 0

    marker = {
        "status": "FINAL",
        "run_date": run_date,
        "manifest_sha256": current_hash,
        "finalized_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    final_blob.upload_from_string(
        json.dumps(marker, indent=2),
        content_type="application/json",
        if_generation_match=generation
    )

    print(
        f"FINAL marker created: "
        f"date={run_date}, "
        f"sha256={current_hash}"
    )


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}




def load_fx_staging(**context):
    """
    Load validated Spark FX Parquet into BigQuery staging.
    Safe to replay for the same logical batch.
    """

    print("=" * 75)
    print("TASK: LOAD FX REFERENCE DATA INTO BIGQUERY STAGING")
    print("OBJECTIVE: Persist validated daily exchange rates")
    print("SOURCE: Dataproc-generated Parquet")
    print("TARGET: BigQuery FX staging table")
    print("=" * 75)

    info = context["ti"].xcom_pull(
        task_ids="transform_items_spark"
    )

    if not info or not info.get("fx_output_path"):
        raise RuntimeError(
            "Missing FX output path from Spark task"
        )

    batch_id = info["batch_id"]
    run_date = info["run_date"]

    fx_staging = (
        f"{PROJECT}.ecommerce_dev_staging.fx_rates"
    )

    parquet_uri = (
        f"{info['fx_output_path']}/*.parquet"
    )

    print("BUSINESS DATE:", run_date)
    print("AIRFLOW RUN ID:", context.get("run_id"))
    print("BATCH ID:", batch_id)
    print("PARQUET INPUT:", parquet_uri)
    print("STAGING TARGET:", fx_staging)

    client = bigquery.Client(project=PROJECT)

    target = client.get_table(fx_staging)

    # Spark supplies the four reference-data columns.
    # Batch metadata is added by BigQuery.
    source_schema = [
        field
        for field in target.schema
        if field.name not in (
            "batch_id",
            "loaded_at",
        )
    ]

    expected_columns = {
        "rate_date",
        "currency",
        "rate_to_usd",
        "source",
    }

    actual_columns = {
        field.name for field in source_schema
    }

    if actual_columns != expected_columns:
        raise RuntimeError(
            "Unexpected FX staging schema: "
            f"{sorted(actual_columns)}"
        )

    safe_batch = re.sub(
        r"[^A-Za-z0-9_]",
        "_",
        batch_id,
    )

    temp_table = (
        f"{PROJECT}.ecommerce_dev_staging."
        f"fx_load_{safe_batch}"
    )

    print("TEMPORARY LOAD TABLE:", temp_table)
    print("STEP 1/3: Loading Parquet using explicit schema")

    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        ),
        schema=source_schema,
    )

    load_job = client.load_table_from_uri(
        parquet_uri,
        temp_table,
        job_config=load_config,
        location=REGION,
    )

    load_job.result()

    loaded_rows = load_job.output_rows

    print("PARQUET LOAD JOB:", load_job.job_id)
    print("PARQUET ROWS:", loaded_rows)

    if loaded_rows is None or loaded_rows == 0:
        raise RuntimeError(
            "DATA QUALITY FAILURE: "
            "FX Parquet contains zero records"
        )

    temp = client.get_table(temp_table)

    temp.expires = (
        datetime.now(timezone.utc)
        + timedelta(days=2)
    )

    client.update_table(temp, ["expires"])

    query_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_id",
                "STRING",
                batch_id,
            )
        ]
    )

    # Insert once per stable logical batch.
    # Existing batch records are preserved on replay.
    insert_sql = f"""
    INSERT INTO `{fx_staging}` (
        rate_date,
        currency,
        rate_to_usd,
        source,
        batch_id,
        loaded_at
    )
    SELECT
        rate_date,
        currency,
        rate_to_usd,
        source,
        @batch_id,
        CURRENT_TIMESTAMP()
    FROM `{temp_table}`
    WHERE NOT EXISTS (
        SELECT 1
        FROM `{fx_staging}`
        WHERE batch_id = @batch_id
    )
    """

    print("STEP 2/3: Idempotent staging insertion")

    insert_job = client.query(
        insert_sql,
        job_config=query_config,
        location=REGION,
    )

    insert_job.result()

    print("INSERT JOB:", insert_job.job_id)
    print(
        "NEW STAGING ROWS:",
        insert_job.num_dml_affected_rows,
    )

    # Verify counts, business-key uniqueness and actual
    # values against the newly loaded Parquet snapshot.
    check_sql = f"""
    WITH incoming AS (
        SELECT
            rate_date,
            currency,
            rate_to_usd,
            source
        FROM `{temp_table}`
    ),
    staged AS (
        SELECT
            rate_date,
            currency,
            rate_to_usd,
            source
        FROM `{fx_staging}`
        WHERE batch_id = @batch_id
    )
    SELECT
        (SELECT COUNT(*) FROM incoming)
            AS incoming_records,

        (SELECT COUNT(*) FROM staged)
            AS staging_records,

        (
            SELECT COUNT(DISTINCT TO_JSON_STRING(STRUCT(rate_date, currency)))
            FROM staged
        ) AS unique_rates,

        (
            SELECT COUNT(*)
            FROM incoming i
            LEFT JOIN staged s
              ON i.rate_date = s.rate_date
             AND i.currency = s.currency
            WHERE s.currency IS NULL
               OR i.rate_to_usd
                    IS DISTINCT FROM s.rate_to_usd
               OR i.source
                    IS DISTINCT FROM s.source
        ) AS missing_or_mismatched
    """

    print("STEP 3/3: FX staging reconciliation")

    check_job = client.query(
        check_sql,
        job_config=query_config,
        location=REGION,
    )

    result = next(check_job.result())

    print("VALIDATION JOB:", check_job.job_id)
    print("INCOMING RECORDS:", result.incoming_records)
    print("STAGING RECORDS:", result.staging_records)
    print("UNIQUE FX KEYS:", result.unique_rates)
    print(
        "MISSING OR MISMATCHED:",
        result.missing_or_mismatched,
    )

    if not (
        loaded_rows
        == result.incoming_records
        == result.staging_records
        == result.unique_rates
    ):
        raise RuntimeError(
            "DATA QUALITY FAILURE: "
            "FX staging count reconciliation failed"
        )

    if result.missing_or_mismatched != 0:
        raise RuntimeError(
            "DATA QUALITY FAILURE: "
            "FX staging values do not match Parquet"
        )

    print("FX STAGING RECONCILIATION: PASSED")
    print("FX STAGING TASK: SUCCESS")
    print("=" * 75)

    return {
        **info,
        "fx_staging_records": result.staging_records,
        "fx_unique_rates": result.unique_rates,
    }


# ======================================================
# NEW TASK 2: MERGE FX INTO CURATED BIGQUERY
# ======================================================

def merge_fx_rates(**context):
    """
    Incrementally merge daily FX rates into curated data.
    """

    print("=" * 75)
    print("TASK: MERGE FX REFERENCE DATA INTO CURATED")
    print("OBJECTIVE: Maintain reusable historical exchange rates")
    print("BUSINESS KEY: rate_date + currency")
    print("LOAD STRATEGY: Incremental BigQuery MERGE")
    print("=" * 75)

    info = context["ti"].xcom_pull(
        task_ids="load_fx_staging"
    )

    if not info:
        raise RuntimeError(
            "Missing FX staging result"
        )

    batch_id = info["batch_id"]

    print("BUSINESS DATE:", info["run_date"])
    print("AIRFLOW RUN ID:", context.get("run_id"))
    print("BATCH ID:", batch_id)
    print("STAGING RECORDS:", info["fx_staging_records"])

    print("")
    print("STEP 1/2: Executing incremental FX MERGE")
    print("SQL: 06_merge_fx_rates.sql")

    merge_job = execute_sql(
        "06_merge_fx_rates.sql",
        batch_id=batch_id,
    )

    print("MERGE JOB ID:", merge_job)
    print("CURATED FX MERGE: COMPLETED")

    print("")
    print("STEP 2/2: Running FX data quality checks")
    print("SQL: 05_fx_rates_quality.sql")

    quality_job = execute_sql(
        "05_fx_rates_quality.sql",
        batch_id=batch_id,
    )

    print("QUALITY JOB ID:", quality_job)
    print("FX DATA QUALITY: PASSED")
    print("FX CURATED TASK: SUCCESS")
    print("=" * 75)

    return {
        **info,
        "fx_merge_job_id": merge_job,
        "fx_quality_job_id": quality_job,
        "fx_status": "SUCCESS",
    }




# ======================================================
# CUSTOMER PIPELINE — SPARK, STAGING AND SCD TYPE 2
# ======================================================

@log_pipeline_task("transform_customers_spark")
def transform_customers(**context):

    ti = context["ti"]

    info = ti.xcom_pull(
        task_ids="validate_manifest"
    )

    run_date = info["run_date"]
    batch_id = info["batch_id"]
    source_rows = info["customer_source_rows"]

    print("=" * 65)
    print("CUSTOMER TRANSFORMATION")
    print("Business date:", run_date)
    print("Batch ID:", batch_id)
    print("Actual source CSV rows:", source_rows)

    # Header-only file is a legitimate no-op.
    if source_rows == 0:
        print("No customer records for this business date.")
        print("Spark submission skipped.")
        print("No customer deletion will be performed.")

        return {
            **info,
            "customer_status": "EMPTY",
            "customer_valid_rows": 0,
        }

    attempt = ti.try_number

    base_path = (
        f"gs://{PROCESSED}/customers/"
        f"run_date={run_date}/"
        f"batch_id={batch_id}/"
        f"attempt={attempt}"
    )

    valid_path = f"{base_path}/valid"
    quarantine_path = f"{base_path}/quarantine"
    metrics_path = f"{base_path}/metrics"

    spark_batch_id = f"{batch_id}-customers-a{attempt}"

    client = dataproc_v1.BatchControllerClient(
        client_options={
            "api_endpoint": f"{REGION}-dataproc.googleapis.com"
        }
    )

    request = dataproc_v1.CreateBatchRequest(
        parent=f"projects/{PROJECT}/locations/{REGION}",
        batch_id=spark_batch_id,
        batch=dataproc_v1.Batch(
            pyspark_batch=dataproc_v1.PySparkBatch(
                main_python_file_uri=(
                    f"gs://{RAW}/scripts/spark/"
                    "transform_customers.py"
                ),
                args=[
                    "--run-date", run_date,
                    "--input-path", info["input_path"],
                    "--output-path", valid_path,
                    "--quarantine-path", quarantine_path,
                    "--metrics-path", metrics_path,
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

    print("Submitting Dataproc batch:", spark_batch_id)
    print("Valid output:", valid_path)
    print("Quarantine output:", quarantine_path)
    print("Persistent metrics:", metrics_path)

    operation = client.create_batch(request=request)
    result = operation.result(timeout=3600)

    print("Dataproc completed:", result.name)

    # Read persisted Spark metrics rather than assuming
    # that a successful Spark job produced valid records.

    prefix = metrics_path.split(
        f"gs://{PROCESSED}/", 1
    )[1]

    storage_client = storage.Client(project=PROJECT)
    bucket = storage_client.bucket(PROCESSED)

    metric_blobs = [
        blob for blob in bucket.list_blobs(
            prefix=prefix + "/"
        )
        if "/part-" in blob.name
        and blob.name.endswith(".json")
    ]

    if not metric_blobs:
        raise RuntimeError(
            "Customer Spark metrics were not published"
        )

    metrics = []

    for blob in metric_blobs:
        for line in blob.download_as_text().splitlines():
            if line.strip():
                metrics.append(json.loads(line))

    if len(metrics) != 1:
        raise RuntimeError(
            f"Expected one customer metrics record, "
            f"found {len(metrics)}"
        )

    spark_metrics = metrics[0]

    raw_count = int(spark_metrics["raw_count"])
    invalid_count = int(spark_metrics["invalid_count"])
    valid_count = int(
        spark_metrics["final_valid_count"]
    )

    if raw_count != source_rows:
        raise RuntimeError(
            f"Source/Spark row mismatch: "
            f"{source_rows} vs {raw_count}"
        )

    if valid_count == 0:
        raise RuntimeError(
            "Nonempty customer source produced zero valid "
            "customers. Inspect quarantine before proceeding."
        )

    print("CUSTOMER SPARK VALIDATION SUCCESSFUL")
    print("Raw rows:", raw_count)
    print("Invalid rows:", invalid_count)
    print("Final unique customers:", valid_count)
    print("Additive columns:",
          spark_metrics.get("additive_columns"))

    return {
        **info,
        "customer_status": "PROCESSED",
        "customer_spark_batch_id": spark_batch_id,
        "customer_valid_path": valid_path,
        "customer_quarantine_path": quarantine_path,
        "customer_metrics_path": metrics_path,
        "customer_valid_rows": valid_count,
        "customer_invalid_rows": invalid_count,
    }


@log_pipeline_task("load_customers_staging")
def load_customers_staging(**context):

    ti = context["ti"]

    info = ti.xcom_pull(
        task_ids="transform_customers_spark"
    )

    if info["customer_status"] == "EMPTY":
        print("Customer staging load skipped: empty source.")
        return info

    client = bigquery.Client(project=PROJECT)

    target = (
        f"{PROJECT}.ecommerce_dev_staging."
        "customers_silver_load"
    )

    batch_id = info["batch_id"]
    run_date = info["run_date"]
    expected_rows = info["customer_valid_rows"]

    target_table = client.get_table(target)

    metadata_columns = {
        "logical_date",
        "batch_id",
        "loaded_at",
    }

    source_schema = [
        field for field in target_table.schema
        if field.name not in metadata_columns
    ]

    source_columns = [
        field.name for field in source_schema
    ]

    expected_columns = [
        "customer_id",
        "customer_name",
        "email",
        "phone",
        "address",
        "city",
        "registration_date",
        "source_version",
        "source_updated_at",
    ]

    if source_columns != expected_columns:
        raise RuntimeError(
            f"Unexpected customer staging schema: "
            f"{source_columns}"
        )

    safe_batch = re.sub(
        r"[^a-zA-Z0-9_]", "_", batch_id
    )

    temp_table = (
        f"{PROJECT}.ecommerce_dev_staging."
        f"customers_load_{safe_batch}"
    )

    parquet_uri = (
        f"{info['customer_valid_path']}/*.parquet"
    )

    print("CUSTOMER STAGING LOAD")
    print("Target:", target)
    print("Temporary table:", temp_table)
    print("Parquet:", parquet_uri)
    print("Expected unique rows:", expected_rows)

    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        schema=source_schema,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        ),
    )

    load_job = client.load_table_from_uri(
        parquet_uri,
        temp_table,
        job_config=load_config,
        location=REGION,
    )

    load_job.result()

    if load_job.output_rows != expected_rows:
        raise RuntimeError(
            f"Customer Parquet row mismatch: "
            f"expected={expected_rows}, "
            f"loaded={load_job.output_rows}"
        )

    client.update_table(
        client.get_table(temp_table).__class__(
            temp_table
        ),
        [],
    ) if False else None

    # Expire the temporary table automatically.
    temp = client.get_table(temp_table)
    temp.expires = datetime.now(timezone.utc) + timedelta(days=2)
    client.update_table(temp, ["expires"])

    column_list = ", ".join(source_columns)

    parameters = [
        bigquery.ScalarQueryParameter(
            "batch_id", "STRING", batch_id
        ),
        bigquery.ScalarQueryParameter(
            "run_date", "DATE", run_date
        ),
        bigquery.ScalarQueryParameter(
            "expected_rows", "INT64", expected_rows
        ),
    ]

    sql = f"""
    ASSERT (
        SELECT COUNT(*) = COUNT(DISTINCT customer_id)
        FROM `{temp_table}`
    ) AS 'Duplicate customers in temporary staging';

    ASSERT (
        SELECT COUNT(*) = @expected_rows
        FROM `{temp_table}`
    ) AS 'Unexpected temporary customer count';

    BEGIN TRANSACTION;

    INSERT INTO `{target}` (
        {column_list},
        logical_date,
        batch_id,
        loaded_at
    )
    SELECT
        {column_list},
        @run_date,
        @batch_id,
        CURRENT_TIMESTAMP()
    FROM `{temp_table}`
    WHERE NOT EXISTS (
        SELECT 1
        FROM `{target}`
        WHERE batch_id = @batch_id
    );

    ASSERT (
        SELECT COUNT(*) = @expected_rows
        FROM `{target}`
        WHERE batch_id = @batch_id
    ) AS 'Persistent customer staging count mismatch';

    ASSERT (
        SELECT COUNT(*) = COUNT(DISTINCT customer_id)
        FROM `{target}`
        WHERE batch_id = @batch_id
    ) AS 'Duplicate customers in persistent staging';

    ASSERT (
        SELECT COUNT(*) = 0
        FROM `{temp_table}` s
        JOIN `{target}` t
          ON s.customer_id = t.customer_id
         AND t.batch_id = @batch_id
        WHERE s.customer_name IS DISTINCT FROM t.customer_name
           OR s.email IS DISTINCT FROM t.email
           OR s.phone IS DISTINCT FROM t.phone
           OR s.address IS DISTINCT FROM t.address
           OR s.city IS DISTINCT FROM t.city
           OR s.registration_date
                IS DISTINCT FROM t.registration_date
           OR s.source_version
                IS DISTINCT FROM t.source_version
           OR s.source_updated_at
                IS DISTINCT FROM t.source_updated_at
           OR t.logical_date IS DISTINCT FROM @run_date
    ) AS 'Existing customer batch differs from Spark output';

    COMMIT TRANSACTION;

    SELECT
        COUNT(*) AS staging_rows,
        COUNT(DISTINCT customer_id) AS unique_customers
    FROM `{target}`
    WHERE batch_id = @batch_id;
    """

    query_job = client.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=parameters
        ),
        location=REGION,
    )

    rows = list(query_job.result())
    result = dict(rows[0].items())

    print("CUSTOMER STAGING RECONCILED")
    print("Load job:", load_job.job_id)
    print("Query job:", query_job.job_id)
    print(json.dumps(result, default=str, indent=2))

    return {
        **info,
        "customer_staging_table": target,
        "customer_staging_rows": result["staging_rows"],
        "customer_staging_job_id": query_job.job_id,
    }



@log_pipeline_task("load_customer_pii_vault")
def load_customer_pii_vault(**context):
    import base64
    import hashlib
    import hmac
    import uuid
    from datetime import datetime, timedelta, timezone

    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    ti = context["ti"]
    info = ti.xcom_pull(task_ids="load_customers_staging")

    if info["customer_status"] == "EMPTY":
        print("No customer PII to process.")
        return info

    batch_id = info["batch_id"]
    client = bigquery.Client(project=PROJECT)

    parameters = [
        bigquery.ScalarQueryParameter(
            "batch_id", "STRING", batch_id
        )
    ]

    # Identify only customers missing an existing token.
    missing_sql = f"""
    SELECT DISTINCT s.customer_id
    FROM `{PROJECT}.ecommerce_dev_staging.customers_silver_load` s
    LEFT JOIN
      `{PROJECT}.ecommerce_dev_restricted.customer_token_mapping` m
    USING (customer_id)
    WHERE s.batch_id = @batch_id
      AND m.customer_id IS NULL
    """

    missing = list(client.query(
        missing_sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=parameters
        ),
        location=REGION
    ).result())

    print("Customers requiring new tokens:", len(missing))

    if missing:
        credentials, _ = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )

        session = AuthorizedSession(credentials)

        secret_url = (
            "https://secretmanager.googleapis.com/v1/"
            f"projects/{PROJECT}/secrets/"
            "ecommerce-customer-hmac-key/versions/latest:access"
        )

        response = session.get(secret_url, timeout=30)
        response.raise_for_status()

        encoded = response.json()["payload"]["data"]
        key = base64.urlsafe_b64decode(
            encoded + "=" * (-len(encoded) % 4)
        )

        token_rows = [
            {
                "customer_id": row.customer_id,
                "customer_token": hmac.new(
                    key,
                    row.customer_id.encode(),
                    hashlib.sha256
                ).hexdigest()
            }
            for row in missing
        ]

        temp_table = (
            f"{PROJECT}.ecommerce_dev_restricted."
            f"token_load_{uuid.uuid4().hex}"
        )

        table = bigquery.Table(
            temp_table,
            schema=[
                bigquery.SchemaField(
                    "customer_id", "STRING", mode="REQUIRED"
                ),
                bigquery.SchemaField(
                    "customer_token", "STRING", mode="REQUIRED"
                )
            ]
        )

        table.expires = (
            datetime.now(timezone.utc) + timedelta(days=1)
        )

        client.create_table(table)

        try:
            client.load_table_from_json(
                token_rows,
                temp_table,
                location=REGION,
                job_config=bigquery.LoadJobConfig(
                    write_disposition="WRITE_TRUNCATE"
                )
            ).result()

            mapping_sql = f"""
            MERGE
              `{PROJECT}.ecommerce_dev_restricted.customer_token_mapping` T
            USING `{temp_table}` S
            ON T.customer_id = S.customer_id
            WHEN NOT MATCHED THEN
              INSERT (customer_id, customer_token)
              VALUES (S.customer_id, S.customer_token)
            """

            client.query(
                mapping_sql,
                location=REGION
            ).result()

        finally:
            client.delete_table(
                temp_table, not_found_ok=True
            )

    # Load raw PII into the restricted vault before
    # allowing the curated SCD2 merge to proceed.
    storage_client = storage.Client(project=PROJECT)

    vault_sql = (
        storage_client.bucket(RAW)
        .blob("scripts/sql/02_load_pii_vault.sql")
        .download_as_text()
    )

    job = client.query(
        vault_sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=parameters
        ),
        location=REGION
    )

    job.result()

    print("Restricted PII vault load completed.")
    print("Vault BigQuery job:", job.job_id)

    return info


@log_pipeline_task("merge_dim_customers")
def merge_dim_customers(**context):

    ti = context["ti"]

    info = ti.xcom_pull(
        task_ids="load_customers_staging"
    )

    if info["customer_status"] == "EMPTY":
        print("SCD2 MERGE skipped: no customer records.")
        print("Existing customer dimension preserved.")
        return info

    if (
        info["customer_staging_rows"]
        != info["customer_valid_rows"]
    ):
        raise RuntimeError(
            "Customer staging reconciliation failed"
        )

    client = bigquery.Client(project=PROJECT)
    storage_client = storage.Client(project=PROJECT)

    sql = (
        storage_client.bucket(RAW)
        .blob("scripts/sql/05_merge_dim_customers.sql")
        .download_as_text()
    )

    batch_id = info["batch_id"]

    print("EXECUTING TRANSACTIONAL CUSTOMER SCD2")
    print("Batch ID:", batch_id)
    print("Apply changes: TRUE")
    print("Input customers:", info["customer_valid_rows"])

    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_id", "STRING", batch_id
            ),
            bigquery.ScalarQueryParameter(
                "apply_changes", "BOOL", True
            ),
        ]
    )

    job = client.query(
        sql,
        job_config=config,
        location=REGION,
    )

    job.result()

    print("CUSTOMER SCD2 COMPLETED")
    print("BigQuery job:", job.job_id)

    # Persisted state verification after the transaction.

    verification_sql = f"""
    SELECT
        COUNT(*) AS total_records,
        COUNT(DISTINCT customer_id) AS distinct_customers,
        COUNTIF(is_current) AS current_customers,
        COUNTIF(NOT is_current) AS historical_records,
        COUNTIF(source_version IS NULL)
            AS missing_source_versions,
        COUNTIF(source_updated_at IS NULL)
            AS missing_source_timestamps
    FROM
        `{PROJECT}.ecommerce_dev_curated.dim_customers`
    """

    verification_job = client.query(
        verification_sql,
        location=REGION,
    )

    verification = dict(
        list(verification_job.result())[0].items()
    )

    if (
        verification["current_customers"]
        != verification["distinct_customers"]
        or verification["missing_source_versions"] != 0
        or verification["missing_source_timestamps"] != 0
    ):
        raise RuntimeError(
            f"Post-commit customer validation failed: "
            f"{verification}"
        )

    print("PERSISTED CUSTOMER DIMENSION VERIFIED")
    print(json.dumps(
        verification,
        default=str,
        indent=2,
    ))

    return {
        **info,
        "customer_scd2_job_id": job.job_id,
        "customer_verification_job_id": (
            verification_job.job_id
        ),
        "customer_dimension_stats": verification,
    }


with DAG(
    dag_id="ecommerce_daily_ingestion",
    description="Daily ecommerce file ingestion and Spark processing",
    default_args=default_args,
    start_date=datetime(2026, 12, 27, tzinfo=timezone.utc),
    schedule="0 6 * * *",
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

    fx_load = PythonOperator(
        task_id="load_fx_staging",
        python_callable=load_fx_staging,
    )

    merge = PythonOperator(
        task_id="merge_fact_items",
        python_callable=merge_fact_items,
    )

    fx_merge = PythonOperator(
        task_id="merge_fx_rates",
        python_callable=merge_fx_rates,
    )

    marts = PythonOperator(
        task_id="refresh_marts",
        python_callable=refresh_marts,
    )

    quality = PythonOperator(
        task_id="run_data_quality",
        python_callable=run_data_quality,
    )


    customer_transform = PythonOperator(
        task_id="transform_customers_spark",
        python_callable=transform_customers,
        execution_timeout=timedelta(minutes=70),
    )

    customer_load = PythonOperator(
        task_id="load_customers_staging",
        python_callable=load_customers_staging,
    )

    customer_vault = PythonOperator(
        task_id="load_customer_pii_vault",
        python_callable=load_customer_pii_vault,
    )

    customer_merge = PythonOperator(
        task_id="merge_dim_customers",
        python_callable=merge_dim_customers,
    )

    metrics = PythonOperator(
        task_id="publish_pipeline_metrics",
        python_callable=publish_metrics,
    )


    partition_status = PythonOperator(
        task_id="publish_partition_status",
        python_callable=publish_partition_status,
    )

    (
        generate
        >> validate
        >> transform
        >> load
        >> fx_load
        >> merge
        >> fx_merge
        >> quality
        >> metrics
    )

    (
        validate
        >> customer_transform
        >> customer_load
        >> customer_vault
        >> customer_merge
    )

    fx_merge >> marts
    customer_merge >> marts
    marts >> quality


    wait_for_finality = DateTimeSensor(
        task_id="wait_for_finality",
        target_time=(
            "{{ (data_interval_start.replace("
            "hour=0, minute=0, second=0, microsecond=0) + "
            "macros.timedelta(days=1, hours=8))"
            ".isoformat() }}"
        ),
        mode="reschedule",
        poke_interval=300,
        timeout=10800,
    )

    finalize_marker = PythonOperator(
        task_id="finalize_partition_marker",
        python_callable=finalize_partition_marker,
    )

    publish_final = PythonOperator(
        task_id="publish_final_status",
        python_callable=publish_partition_status,
    )

    metrics >> partition_status
    partition_status >> wait_for_finality
    wait_for_finality >> finalize_marker
    finalize_marker >> publish_final
