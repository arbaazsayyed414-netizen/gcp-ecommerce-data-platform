import hashlib
import json
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator
)

from google.cloud import bigquery, storage
from google.cloud import dataproc_v1

PROJECT = "ecommerce-de-assessment"
REGION = "us-central1"
RAW = f"{PROJECT}-ecommerce-dev-raw"
PROCESSED = f"{PROJECT}-ecommerce-dev-processed"

STAGING = f"{PROJECT}.ecommerce_dev_staging.products_silver_load"
DIMENSION = f"{PROJECT}.ecommerce_dev_curated.dim_products"


def validate_manifest(**context):
    run_date = context["dag_run"].conf.get("run_date") or context["data_interval_end"].date().isoformat()
    ti = context["ti"]

    storage_client = storage.Client(project=PROJECT)
    bucket = storage_client.bucket(RAW)

    prefix = (
        f"source_files/scenario=daily/"
        f"run_date={run_date}/"
    )

    blobs = list(storage_client.list_blobs(RAW, prefix=prefix))
    names = [b.name for b in blobs]

    manifests = [n for n in names if n.endswith("/manifest.json")]
    markers = [n for n in names if n.endswith("/_SUCCESS")]
    products = [n for n in names if n.endswith("/products.csv")]

    if not all(len(x) == 1 for x in [manifests, markers, products]):
        raise RuntimeError(
            f"Incomplete weekly bundle: {names}"
        )

    manifest_bytes = bucket.blob(manifests[0]).download_as_bytes()
    marker_bytes = bucket.blob(markers[0]).download_as_bytes()
    product_bytes = bucket.blob(products[0]).download_as_bytes()

    manifest = json.loads(manifest_bytes)

    try:
        marker = json.loads(marker_bytes)
    except (ValueError, UnicodeDecodeError):
        marker = {}

    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()

    if marker.get("manifest_sha256"):
        if marker["manifest_sha256"] != manifest_hash:
            raise RuntimeError("Manifest checksum mismatch")

    if manifest.get("run_date") != run_date:
        raise RuntimeError("Manifest business date mismatch")

    entries = manifest.get("files", [])

    product_entries = [
        entry for entry in entries
        if any(
            str(value).endswith("products.csv")
            for value in entry.values()
        )
    ]

    if len(product_entries) != 1:
        raise RuntimeError("Product missing from manifest")

    entry = product_entries[0]
    expected_hash = (
        entry.get("sha256")
        or entry.get("checksum")
    )

    actual_hash = hashlib.sha256(product_bytes).hexdigest()

    if expected_hash and expected_hash != actual_hash:
        raise RuntimeError("Product checksum mismatch")

    source_rows = max(
        0, len(product_bytes.splitlines()) - 1
    )

    if source_rows == 0:
        raise RuntimeError("Empty weekly product file")

    batch_id = "prod-" + hashlib.sha256(
        f"{ti.run_id}:{run_date}".encode()
    ).hexdigest()[:20]

    print("WEEKLY PRODUCT BUNDLE VALIDATED")
    print("Business date:", run_date)
    print("Products:", source_rows)
    print("SHA256:", actual_hash)
    print("Batch:", batch_id)

    return {
        "run_date": run_date,
        "batch_id": batch_id,
        "source_rows": source_rows,
        "input_path": f"gs://{RAW}/{products[0]}",
    }


def transform_products(**context):
    ti = context["ti"]
    info = ti.xcom_pull(task_ids="validate_product_manifest")

    attempt = ti.try_number
    batch_id = info["batch_id"]

    base = (
        f"gs://{PROCESSED}/products/"
        f"run_date={info['run_date']}/"
        f"batch_id={batch_id}/attempt={attempt}"
    )

    valid_path = f"{base}/valid"
    quarantine_path = f"{base}/quarantine"
    metrics_path = f"{base}/metrics"

    spark_batch = f"{batch_id}-a{attempt}"

    client = dataproc_v1.BatchControllerClient(
        client_options={
            "api_endpoint": f"{REGION}-dataproc.googleapis.com"
        }
    )

    operation = client.create_batch(
        request=dataproc_v1.CreateBatchRequest(
            parent=f"projects/{PROJECT}/locations/{REGION}",
            batch_id=spark_batch,
            batch=dataproc_v1.Batch(
                pyspark_batch=dataproc_v1.PySparkBatch(
                    main_python_file_uri=(
                        f"gs://{RAW}/scripts/spark/"
                        "transform_products.py"
                    ),
                    args=[
                        "--run-date", info["run_date"],
                        "--input-path", info["input_path"],
                        "--output-path", valid_path,
                        "--quarantine-path", quarantine_path,
                        "--metrics-path", metrics_path,
                    ],
                ),
                runtime_config=dataproc_v1.RuntimeConfig(
                    version="2.2"
                ),
            ),
        )
    )

    operation.result(timeout=1800)

    storage_client = storage.Client(project=PROJECT)

    metrics_prefix = metrics_path.split(
        f"gs://{PROCESSED}/", 1
    )[1]

    metric_files = [
        blob for blob in storage_client.list_blobs(
            PROCESSED, prefix=metrics_prefix + "/"
        )
        if "/part-" in blob.name
    ]

    if not metric_files:
        raise RuntimeError("Spark metrics not found")

    metrics = json.loads(
        metric_files[0].download_as_text().strip()
    )

    if metrics["raw_count"] != info["source_rows"]:
        raise RuntimeError("Spark source count mismatch")

    if metrics["invalid_count"] != 0:
        raise RuntimeError(
            f"Invalid products: {metrics['invalid_count']}"
        )

    valid_rows = metrics["final_unique_products"]

    if valid_rows == 0:
        raise RuntimeError("No valid products")

    print("PRODUCT SPARK SUCCESS")
    print(json.dumps(metrics, indent=2))

    return {
        **info,
        "valid_path": valid_path,
        "valid_rows": valid_rows,
        "spark_batch": spark_batch,
    }


def load_products(**context):
    ti = context["ti"]
    info = ti.xcom_pull(task_ids="transform_products_spark")

    client = bigquery.Client(project=PROJECT)

    target = client.get_table(STAGING)

    schema = [
        field for field in target.schema
        if field.name not in {
            "logical_date", "batch_id", "loaded_at"
        }
    ]

    columns = [field.name for field in schema]

    expected = [
        "product_id",
        "product_name",
        "category",
        "sku",
        "unit_price",
        "currency",
        "stock_quantity",
        "source_version",
        "source_updated_at",
    ]

    if columns != expected:
        raise RuntimeError(f"Unexpected staging schema: {columns}")

    safe_id = hashlib.sha256(
        f"{info['batch_id']}:{ti.try_number}".encode()
    ).hexdigest()[:24]

    temp = (
        f"{PROJECT}.ecommerce_dev_staging."
        f"products_load_{safe_id}"
    )

    load = client.load_table_from_uri(
        info["valid_path"] + "/*.parquet",
        temp,
        job_config=bigquery.LoadJobConfig(
            schema=schema,
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )

    load.result()

    temp_rows = client.get_table(temp).num_rows

    if temp_rows != info["valid_rows"]:
        raise RuntimeError(
            f"Load mismatch: {temp_rows} != {info['valid_rows']}"
        )

    query = f"""
    INSERT INTO `{STAGING}`
    ({','.join(columns)}, logical_date, batch_id, loaded_at)
    SELECT
      {','.join(columns)},
      @run_date,
      @batch_id,
      CURRENT_TIMESTAMP()
    FROM `{temp}`
    WHERE NOT EXISTS (
      SELECT 1
      FROM `{STAGING}`
      WHERE logical_date = @run_date
        AND batch_id = @batch_id
    )
    """

    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "run_date", "DATE", info["run_date"]
            ),
            bigquery.ScalarQueryParameter(
                "batch_id", "STRING", info["batch_id"]
            ),
        ]
    )

    client.query(query, job_config=config).result()

    check = client.query(
        f"""
        SELECT COUNT(*) AS rows_loaded,
               COUNT(DISTINCT product_id) AS unique_products
        FROM `{STAGING}`
        WHERE logical_date = @run_date
          AND batch_id = @batch_id
        """,
        job_config=config,
    ).result()

    result = dict(next(iter(check)))

    if (
        result["rows_loaded"] != info["valid_rows"]
        or result["unique_products"] != info["valid_rows"]
    ):
        raise RuntimeError(
            f"Product staging reconciliation failed: {result}"
        )

    print("PRODUCT STAGING SUCCESS:", result)

    return {
        **info,
        "staging_rows": result["rows_loaded"],
    }


def merge_products(**context):
    ti = context["ti"]
    info = ti.xcom_pull(task_ids="load_products_staging")

    client = bigquery.Client(project=PROJECT)
    storage_client = storage.Client(project=PROJECT)

    sql = (
        storage_client.bucket(RAW)
        .blob("scripts/sql/07_merge_dim_products.sql")
        .download_as_text()
    )

    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_id", "STRING", info["batch_id"]
            )
        ]
    )

    job = client.query(sql, job_config=config)
    job.result()

    print("PRODUCT SCD2 SUCCESS")
    print("Batch:", info["batch_id"])
    print("BigQuery job:", job.job_id)

    return {
        **info,
        "merge_job": job.job_id,
    }


def validate_products(**context):
    client = bigquery.Client(project=PROJECT)

    query = f"""
    SELECT
      COUNT(*) AS total_rows,
      COUNTIF(is_current) AS current_rows,
      COUNT(DISTINCT IF(
        is_current, product_id, NULL
      )) AS unique_current,
      COUNTIF(NOT is_current) AS historical_rows,
      COUNTIF(source_version IS NULL) AS missing_version,
      COUNTIF(source_updated_at IS NULL) AS missing_timestamp,
      COUNTIF(
        NOT is_current AND effective_to IS NULL
      ) AS invalid_history
    FROM `{DIMENSION}`
    """

    result = dict(next(iter(client.query(query).result())))

    if (
        result["current_rows"] == 0
        or result["current_rows"] != result["unique_current"]
        or result["missing_version"] != 0
        or result["missing_timestamp"] != 0
        or result["invalid_history"] != 0
    ):
        raise RuntimeError(
            f"Product dimension validation failed: {result}"
        )

    print("WEEKLY PRODUCT PIPELINE SUCCESS")
    print(json.dumps(result, indent=2))

    return result


with DAG(
    dag_id="ecommerce_weekly_ingestion",
    description="Weekly product ingestion and SCD2",
    start_date=datetime(2026, 12, 27, tzinfo=timezone.utc),
    schedule="0 0 * * 0",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["ecommerce", "weekly", "gcp"],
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
                        "--run-date={{ dag_run.conf.get('run_date') or data_interval_end.strftime('%Y-%m-%d') }}",
                        "--scenario=daily",
                        f"--source-bucket={RAW}",
                        f"--target-bucket={RAW}",
                    ]
                }
            ]
        },
    )

    validate = PythonOperator(
        task_id="validate_product_manifest",
        python_callable=validate_manifest,
    )

    transform = PythonOperator(
        task_id="transform_products_spark",
        python_callable=transform_products,
    )

    load = PythonOperator(
        task_id="load_products_staging",
        python_callable=load_products,
    )

    merge = PythonOperator(
        task_id="merge_dim_products",
        python_callable=merge_products,
    )

    quality = PythonOperator(
        task_id="validate_products",
        python_callable=validate_products,
    )

    generate >> validate >> transform >> load >> merge >> quality
