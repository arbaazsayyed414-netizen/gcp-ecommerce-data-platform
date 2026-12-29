import os
from datetime import date, datetime, timezone

from fastapi import FastAPI, HTTPException
from google.cloud import bigquery

app = FastAPI(
    title="Ecommerce Data Status API",
    version="1.0.0"
)

PROJECT = os.getenv(
    "GOOGLE_CLOUD_PROJECT",
    "ecommerce-de-assessment"
)

LOCATION = os.getenv(
    "BQ_LOCATION",
    "us-central1"
)

TABLE = (
    f"{PROJECT}.ecommerce_dev_operations.partition_status"
)


def execute_query(sql, parameters):
    client = bigquery.Client(project=PROJECT)

    config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    try:
        return list(
            client.query(
                sql,
                job_config=config,
                location=LOCATION
            ).result()
        )
    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Unable to retrieve pipeline metadata"
        )


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/v1/datasets/{name}/partitions/{partition_date}")
def get_partition_status(
    name: str,
    partition_date: date
):
    sql = f"""
        SELECT
            dataset_name,
            partition_date,
            status,
            last_refresh_time,
            row_count,
            data_quality,
            pipeline_run_id
        FROM `{TABLE}`
        WHERE dataset_name = @name
          AND partition_date = @partition_date
        ORDER BY last_refresh_time DESC
        LIMIT 1
    """

    rows = execute_query(
        sql,
        [
            bigquery.ScalarQueryParameter(
                "name", "STRING", name
            ),
            bigquery.ScalarQueryParameter(
                "partition_date",
                "DATE",
                partition_date
            )
        ]
    )

    if not rows:
        raise HTTPException(
            status_code=404,
            detail="Partition metadata not found"
        )

    return dict(rows[0].items())


@app.get("/v1/datasets/{name}/freshness")
def get_freshness(name: str):
    sql = f"""
        SELECT
            dataset_name,
            partition_date AS latest_partition_date,
            last_refresh_time,
            TIMESTAMP_DIFF(
                CURRENT_TIMESTAMP(),
                last_refresh_time,
                SECOND
            ) AS freshness_seconds
        FROM `{TABLE}`
        WHERE dataset_name = @name
        ORDER BY partition_date DESC,
                 last_refresh_time DESC
        LIMIT 1
    """

    rows = execute_query(
        sql,
        [
            bigquery.ScalarQueryParameter(
                "name", "STRING", name
            )
        ]
    )

    if not rows:
        raise HTTPException(
            status_code=404,
            detail="Dataset metadata not found"
        )

    return dict(rows[0].items())
