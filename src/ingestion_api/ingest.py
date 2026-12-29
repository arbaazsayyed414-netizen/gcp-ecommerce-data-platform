import sqlite3
import os
import json
import time
import uuid
import hashlib
import logging
import argparse
import tempfile
import subprocess

from datetime import datetime, timezone
from pathlib import Path

import requests
from google.cloud import storage


# --------------------------------------------------
# 1. Logging configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 2. Runtime configuration
# --------------------------------------------------

SOURCE_API_URL = os.environ["SOURCE_API_URL"].rstrip("/")
RAW_BUCKET = os.environ["RAW_BUCKET"]

PAGE_SIZE = int(os.getenv("PAGE_SIZE", "1000"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))

SUPPORTED_ENTITIES = [
    "customers",
    "products",
    "orders"
]

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id"
}

RETRYABLE_STATUS_CODES = [
    429, 500, 502, 503, 504
]

if PAGE_SIZE < 1 or PAGE_SIZE > 1000:
    raise ValueError(
        "PAGE_SIZE must be between 1 and 1000"
    )

if MAX_RETRIES < 0:
    raise ValueError(
        "MAX_RETRIES cannot be negative"

    )

if REQUEST_TIMEOUT <= 0:
    raise ValueError(
        "REQUEST_TIMEOUT must be positive"
    )
# --------------------------------------------------
# 3. Generate unique run ID
# --------------------------------------------------

def generate_run_id():

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")

    unique_id = uuid.uuid4().hex[:8]

    return f"{timestamp}_{unique_id}"


# --------------------------------------------------
# 4. Generate Cloud Run identity token
# --------------------------------------------------

def get_identity_token():

    result = subprocess.run(
        [
            "gcloud",
            "auth",
            "print-identity-token"
        ],
        capture_output=True,
        text=True,
        check=True
    )

    return result.stdout.strip()


# --------------------------------------------------
# 5. API request with retry
# --------------------------------------------------

def fetch_page(
    session,
    entity,
    offset,
    token
):

    endpoint = (
        f"{SOURCE_API_URL}/api/v1/{entity}"
    )

    headers = {
        "Authorization": f"Bearer {token}"
    }

    params = {
        "limit": PAGE_SIZE,
        "offset": offset
    }

    for attempt in range(MAX_RETRIES + 1):
        response = None
        try:

            response = session.get(
                endpoint,
                headers=headers,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            if (
                response.status_code
                in RETRYABLE_STATUS_CODES
            ):

                response.raise_for_status()

            response.raise_for_status()

            payload = response.json()

            return payload, attempt

        except requests.exceptions.RequestException as error:

            retryable = (
                response is not None
                and response.status_code
                in RETRYABLE_STATUS_CODES
            )

            retryable = retryable or isinstance(
                error,
                (
                    requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout
                )
            )

            if not retryable or attempt == MAX_RETRIES:

                logger.error(
                    "API request failed | entity=%s | offset=%s",
                    entity,
                    offset
                )

                raise

            wait_seconds = 2 ** attempt

            logger.warning(
                "Retrying | entity=%s | offset=%s | "
                "attempt=%s | wait=%ss",
                entity,
                offset,
                attempt + 1,
                wait_seconds
            )

            time.sleep(wait_seconds)


# --------------------------------------------------
# 6. Extract paginated data
# --------------------------------------------------

def validate_primary_key(
    cursor,
    entity,
    record
):

    primary_key = PRIMARY_KEYS[entity]

    value = record.get(primary_key)

    # Reject missing or blank primary keys.
    if value is None or str(value).strip() == "":

        raise ValueError(
            f"Null primary key | "
            f"entity={entity} | "
            f"column={primary_key}"
        )

    try:

        cursor.execute(
            """
            INSERT INTO seen_keys (record_id)
            VALUES (?)
            """,
            (str(value),)
        )

    except sqlite3.IntegrityError:

        raise ValueError(
            f"Duplicate primary key | "
            f"entity={entity} | "
            f"{primary_key}={value}"
        )

def extract_data(
    session,
    entity,
    token,
    output_file
):

    offset = 0
    total_records = 0
    pages_fetched = 0
    retry_count = 0
    expected_count = None

    checksum = hashlib.sha256()

    visited_offsets = set()
    key_database = tempfile.TemporaryDirectory()

    connection = sqlite3.connect(
        os.path.join(
            key_database.name,
            "primary_keys.db"
        )
    )

    cursor = connection.cursor()

    cursor.execute(
        """
        CREATE TABLE seen_keys (
            record_id TEXT PRIMARY KEY
        )
        """
    )

    while True:

        if offset in visited_offsets:

            raise ValueError(
                f"Repeated pagination offset: {offset}"
            )

        visited_offsets.add(offset)

        payload, retries = fetch_page(
            session=session,
            entity=entity,
            offset=offset,
            token=token
        )

        retry_count += retries

        # Accept common response field names.
        records = payload.get(
            "data",
            payload.get("records")
        )

        if records is None:

            raise ValueError(
                f"Records field missing: {list(payload.keys())}"
            )

        if not isinstance(records, list):

            raise ValueError(
                "API records must be a list"
            )

        if expected_count is None:

            expected_count = payload.get(
                "total",
                payload.get("total_count")
            )

            if expected_count is None:

                raise ValueError(
                    "API response does not expose total count. "
                    f"Available fields: {list(payload.keys())}"
                )

        pages_fetched += 1

        for record in records:

            if not isinstance(record, dict):

                raise ValueError(
                    f"Invalid record type: {type(record)}"
                )

            validate_primary_key(
                cursor=cursor,
                entity=entity,
                record=record
            )

            json_line = (
                json.dumps(
                    record,
                    ensure_ascii=False
                ) + "\n"
            ).encode("utf-8")

            output_file.write(json_line)

            checksum.update(json_line)

            total_records += 1

        logger.info(
            "Page=%s | offset=%s | "
            "page_records=%s | total_records=%s",
            pages_fetched,
            offset,
            len(records),
            total_records
        )

        next_offset = payload.get("next_offset")

        if next_offset is None:

            break

        if (
            not isinstance(next_offset, int)
            or next_offset <= offset
        ):

            raise ValueError(
                f"Invalid next_offset: {next_offset}"
            )

        offset = next_offset

    connection.commit()
    connection.close()
    key_database.cleanup()

    if total_records != expected_count:

        raise ValueError(
            "Record count validation failed | "
            f"expected={expected_count} | "
            f"actual={total_records}"
        )

    logger.info(
        "Extraction completed | "
        "entity=%s | records=%s | pages=%s",
        entity,
        total_records,
        pages_fetched
    )

    return {
        "expected_count": expected_count,
        "actual_count": total_records,
        "pages_fetched": pages_fetched,
        "retry_count": retry_count,
        "checksum": f"sha256:{checksum.hexdigest()}"
    }


# --------------------------------------------------
# 7. Upload file to GCS
# --------------------------------------------------

def upload_to_gcs(
    bucket,
    local_file,
    destination_path,
    content_type
):

    blob = bucket.blob(destination_path)

    blob.upload_from_filename(
        local_file,
        content_type=content_type,
        if_generation_match=0,
        checksum="auto"
    )

    gcs_uri = (
        f"gs://{bucket.name}/{destination_path}"
    )

    logger.info(
        "Uploaded successfully | %s",
        gcs_uri
    )

    return gcs_uri


# --------------------------------------------------
# 8. Main ingestion process
# --------------------------------------------------

def ingest(entity):

    run_id = generate_run_id()

    ingestion_timestamp = datetime.now(
        timezone.utc
    )

    ingestion_date = ingestion_timestamp.strftime(
        "%Y-%m-%d"
    )

    base_path = (
        f"api/{entity}/"
        f"ingestion_date={ingestion_date}/"
        f"run_id={run_id}"
    )

    data_path = f"{base_path}/{entity}.jsonl"

    manifest_path = f"{base_path}/manifest.json"

    logger.info(
        "Starting ingestion | entity=%s | run_id=%s",
        entity,
        run_id
    )

    storage_client = storage.Client()

    bucket = storage_client.bucket(RAW_BUCKET)

    token = get_identity_token()

    with tempfile.TemporaryDirectory() as temp_dir:

        local_data_file = os.path.join(
            temp_dir,
            f"{entity}.jsonl"
        )

        local_manifest_file = os.path.join(
            temp_dir,
            "manifest.json"
        )

        # Extract and validate before uploading.
        with requests.Session() as session:

            with open(
                local_data_file,
                "wb"
            ) as output_file:

                metrics = extract_data(
                    session=session,
                    entity=entity,
                    token=token,
                    output_file=output_file
                )

        file_size = os.path.getsize(
            local_data_file
        )

        # Upload data first.
        data_uri = upload_to_gcs(
            bucket=bucket,
            local_file=local_data_file,
            destination_path=data_path,
            content_type="application/x-ndjson"
        )

        # Prepare success manifest.
        manifest = {
            "entity": entity,
            "run_id": run_id,
            "status": "SUCCESS",
            "ingestion_date": ingestion_date,
            "ingestion_timestamp": (
                ingestion_timestamp.isoformat()
            ),
            "completion_timestamp": (
                datetime.now(timezone.utc).isoformat()
            ),
            "source_api": (
                f"{SOURCE_API_URL}/api/v1/{entity}"
            ),
            "expected_count": metrics["expected_count"],
            "actual_count": metrics["actual_count"],
            "pages_fetched": metrics["pages_fetched"],
            "retry_count": metrics["retry_count"],
            "file_format": "jsonl",
            "file_size_bytes": file_size,
            "checksum": metrics["checksum"],
            "file_path": data_uri
        }

        with open(
            local_manifest_file,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                manifest,
                file,
                indent=4
            )

        # Publish manifest LAST.
        manifest_uri = upload_to_gcs(
            bucket=bucket,
            local_file=local_manifest_file,
            destination_path=manifest_path,
            content_type="application/json"
        )

        logger.info(
            "INGESTION SUCCESS | "
            "entity=%s | records=%s | "
            "manifest=%s",
            entity,
            metrics["actual_count"],
            manifest_uri
        )

        return manifest


# --------------------------------------------------
# 9. Command line execution
# --------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="API to GCS ingestion pipeline"
    )

    parser.add_argument(
        "--entity",
        required=True,
        choices=SUPPORTED_ENTITIES
    )

    args = parser.parse_args()

    try:

        ingest(args.entity)

    except Exception:

        logger.exception(
            "INGESTION FAILED | entity=%s",
            args.entity
        )

        raise
