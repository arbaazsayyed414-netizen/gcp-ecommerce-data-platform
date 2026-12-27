import argparse
import hashlib
import json
import logging
import os
import random
import time
import uuid

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import google.auth.transport.requests
import google.oauth2.id_token
import requests

from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage


logging.basicConfig(
    level=logging.INFO,
    format="%(message)s"
)

logger = logging.getLogger(__name__)

API_URL = os.environ["SOURCE_API_URL"].rstrip("/")
RAW_BUCKET = os.environ["RAW_BUCKET"]

PAGE_SIZE = int(os.getenv("PAGE_SIZE", "1000"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "8"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))
MAX_PAGES = int(os.getenv("MAX_PAGES", "10000"))

AUTH_MODE = os.getenv("AUTH_MODE", "iam")
TOKEN_URL = os.getenv("OAUTH_TOKEN_URL", "")
CLIENT_ID = os.getenv("OAUTH_CLIENT_ID", "")
CLIENT_SECRET = os.getenv("OAUTH_CLIENT_SECRET", "")
ACCESS_TOKEN = os.getenv("API_ACCESS_TOKEN", "")

START_PARAM = os.getenv("WINDOW_START_PARAM", "")
END_PARAM = os.getenv("WINDOW_END_PARAM", "")

RETRYABLE = {429, 500, 502, 503, 504}


def log(event, **kwargs):
    logger.info(json.dumps({
        "event": event,
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        **kwargs
    }))


def sha256(data):
    return hashlib.sha256(data).hexdigest()


class RateLimiter:
    def __init__(self, requests_per_second=5):
        self.interval = 1.0 / requests_per_second
        self.last_request = 0.0

    def wait(self):
        now = time.monotonic()
        delay = self.interval - (
            now - self.last_request
        )

        if delay > 0:
            time.sleep(delay)

        self.last_request = time.monotonic()


class AuthProvider:
    def __init__(self):
        self.token = None
        self.expires_at = 0

    def get_token(self, force=False):

        if AUTH_MODE == "iam":
            request = (
                google.auth.transport.requests.Request()
            )

            return google.oauth2.id_token.fetch_id_token(
                request,
                API_URL
            )

        if AUTH_MODE == "static":
            if not ACCESS_TOKEN:
                raise ValueError(
                    "API_ACCESS_TOKEN is required"
                )
            return ACCESS_TOKEN

        if AUTH_MODE == "oauth":
            if not all([
                TOKEN_URL,
                CLIENT_ID,
                CLIENT_SECRET
            ]):
                raise ValueError(
                    "OAuth configuration incomplete"
                )

            if (
                self.token
                and time.time() < self.expires_at - 60
                and not force
            ):
                return self.token

            response = requests.post(
                TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": CLIENT_ID,
                    "client_secret": CLIENT_SECRET
                },
                timeout=30
            )

            response.raise_for_status()
            payload = response.json()

            self.token = payload["access_token"]

            self.expires_at = (
                time.time()
                + int(payload.get("expires_in", 3600))
            )

            return self.token

        raise ValueError(
            f"Unsupported AUTH_MODE: {AUTH_MODE}"
        )


def retry_delay(response, attempt):

    if response is not None:
        retry_after = response.headers.get(
            "Retry-After"
        )

        if retry_after:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                try:
                    parsed = parsedate_to_datetime(
                        retry_after
                    )
                    return max(
                        0.0,
                        (
                            parsed
                            - datetime.now(timezone.utc)
                        ).total_seconds()
                    )
                except (TypeError, ValueError):
                    pass

    ceiling = min(60, 2 ** attempt)

    return random.uniform(0, ceiling)


def fetch_page(
    session,
    auth,
    limiter,
    entity,
    offset,
    window_start,
    window_end
):

    params = {
        "limit": PAGE_SIZE,
        "offset": offset
    }

    if START_PARAM:
        params[START_PARAM] = window_start

    if END_PARAM:
        params[END_PARAM] = window_end

    endpoint = f"{API_URL}/api/v1/{entity}"

    refreshed = False

    for attempt in range(MAX_RETRIES + 1):

        response = None
        limiter.wait()

        try:
            token = auth.get_token(
                force=refreshed
            )

            refreshed = False

            response = session.get(
                endpoint,
                params=params,
                headers={
                    "Authorization": f"Bearer {token}"
                },
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 401:
                if (
                    AUTH_MODE == "oauth"
                    and not refreshed
                ):
                    refreshed = True
                    continue

                response.raise_for_status()

            if response.status_code in RETRYABLE:
                if attempt == MAX_RETRIES:
                    response.raise_for_status()

                delay = retry_delay(
                    response,
                    attempt
                )

                log(
                    "request_retry",
                    entity=entity,
                    offset=offset,
                    status=response.status_code,
                    attempt=attempt + 1,
                    wait_seconds=delay
                )

                time.sleep(delay)
                continue

            response.raise_for_status()

            # Validate JSON before publishing raw bytes.
            response.json()

            return response, attempt

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError
        ):
            if attempt == MAX_RETRIES:
                raise

            delay = retry_delay(None, attempt)

            log(
                "network_retry",
                entity=entity,
                offset=offset,
                attempt=attempt + 1,
                wait_seconds=delay
            )

            time.sleep(delay)

    raise RuntimeError("Retry loop exhausted")


def get_records(payload):

    if isinstance(payload, list):
        return payload

    for key in ("data", "records", "results"):
        if key in payload:
            records = payload[key]

            if isinstance(records, dict):
                for nested in ("data", "records", "results"):
                    if isinstance(
                        records.get(nested),
                        list
                    ):
                        return records[nested]

            if isinstance(records, list):
                return records

    raise ValueError(
        f"Unsupported response structure: "
        f"{list(payload.keys())}"
    )


def publish_immutable(
    bucket,
    object_name,
    content,
    content_type
):

    digest = sha256(content)
    blob = bucket.blob(object_name)

    blob.metadata = {
        "sha256": digest
    }

    try:
        blob.upload_from_string(
            content,
            content_type=content_type,
            if_generation_match=0,
            checksum="auto"
        )

        return digest

    except PreconditionFailed:
        existing = bucket.get_blob(object_name)

        if (
            existing
            and existing.metadata
            and existing.metadata.get("sha256")
            == digest
        ):
            return digest

        raise RuntimeError(
            f"Immutable object conflict: {object_name}"
        )


def extract(args):

    started = time.monotonic()

    execution_id = (
        args.run_id
        or datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%SZ"
        )
        + "_"
        + uuid.uuid4().hex[:8]
    )

    prefix = (
        f"api/entity={args.entity}/"
        f"window_start={args.start}/"
        f"window_end={args.end}/"
        f"run_id={execution_id}"
    )

    storage_client = storage.Client()
    bucket = storage_client.bucket(RAW_BUCKET)

    session = requests.Session()
    auth = AuthProvider()
    limiter = RateLimiter(5)

    pages = []
    offset = 0
    total_records = 0
    retry_count = 0

    log(
        "extraction_started",
        entity=args.entity,
        run_id=execution_id,
        window_start=args.start,
        window_end=args.end
    )

    try:

        for page_number in range(MAX_PAGES):

            response, retries = fetch_page(
                session,
                auth,
                limiter,
                args.entity,
                offset,
                args.start,
                args.end
            )

            retry_count += retries

            payload = response.json()
            records = get_records(payload)

            # Preserve the original response bytes.
            raw_content = response.content

            filename = (
                f"pages/page_{page_number:06d}.json"
            )

            object_name = f"{prefix}/{filename}"

            digest = publish_immutable(
                bucket,
                object_name,
                raw_content,
                "application/json"
            )

            pages.append({
                "page_number": page_number,
                "offset": offset,
                "records": len(records),
                "bytes": len(raw_content),
                "sha256": digest,
                "object": object_name
            })

            total_records += len(records)

            log(
                "page_extracted",
                entity=args.entity,
                run_id=execution_id,
                page_number=page_number,
                offset=offset,
                records=len(records),
                retries=retries
            )

            if not records:
                break

            next_offset = payload.get("next_offset")

            has_more = payload.get("has_more")

            if has_more is False:
                break

            if next_offset is not None:
                next_offset = int(next_offset)

                if next_offset <= offset:
                    raise ValueError(
                        "Pagination did not advance"
                    )

                offset = next_offset
                continue

            if len(records) < PAGE_SIZE:
                break

            offset += PAGE_SIZE

        else:
            raise RuntimeError(
                f"Exceeded MAX_PAGES={MAX_PAGES}"
            )

        duration = round(
            time.monotonic() - started,
            2
        )

        manifest = {
            "status": "SUCCESS",
            "entity": args.entity,
            "run_id": execution_id,
            "window_start": args.start,
            "window_end": args.end,
            "window_filter_enabled": bool(
                START_PARAM and END_PARAM
            ),
            "total_pages": len(pages),
            "total_records_including_duplicates":
                total_records,
            "retry_count": retry_count,
            "duration_seconds": duration,
            "pages": pages
        }

        manifest_bytes = json.dumps(
            manifest,
            indent=2,
            sort_keys=True
        ).encode("utf-8")

        manifest_digest = publish_immutable(
            bucket,
            f"{prefix}/manifest.json",
            manifest_bytes,
            "application/json"
        )

        marker = json.dumps({
            "status": "SUCCESS",
            "run_id": execution_id,
            "manifest_sha256": manifest_digest,
            "completed_at": datetime.now(
                timezone.utc
            ).isoformat()
        }).encode("utf-8")

        # Publish success marker strictly last.
        publish_immutable(
            bucket,
            f"{prefix}/_SUCCESS",
            marker,
            "application/json"
        )

        log(
            "extraction_completed",
            entity=args.entity,
            run_id=execution_id,
            records=total_records,
            pages=len(pages),
            retries=retry_count,
            duration_seconds=duration,
            prefix=prefix
        )

    except Exception as error:

        log(
            "extraction_failed",
            entity=args.entity,
            run_id=execution_id,
            error=str(error),
            pages_completed=len(pages)
        )

        raise

    finally:
        session.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--entity",
        choices=["orders", "customers", "products"],
        default="orders"
    )

    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--run-id")

    args = parser.parse_args()

    extract(args)
