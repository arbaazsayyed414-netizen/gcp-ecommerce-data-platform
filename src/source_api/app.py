import csv
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from google.cloud import storage

app = FastAPI(
    title="Ecommerce Source API",
    description="Synthetic operational data source",
    version="2.0.0"
)

DATA_DIR = Path(__file__).parent / "data"

BUCKET = os.getenv(
    "ORDERS_BUCKET",
    "ecommerce-de-assessment-ecommerce-dev-raw"
)

OBJECT = os.getenv(
    "ORDERS_OBJECT",
    "reference/orders.csv"
)

DB_PATH = "/tmp/ecommerce_orders.sqlite"
CSV_PATH = "/tmp/ecommerce_orders.csv"

ALLOWED_ENTITIES = {"orders", "customers", "products"}

DATA = {}
ORDER_COUNT = 0


def parse_timestamp(value):
    if not value:
        return None

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(
                tzinfo=timezone.utc
            )

        return parsed.astimezone(timezone.utc)

    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid timestamp: {value}"
        )


def timestamp_key(value):
    return parse_timestamp(value).isoformat(
        timespec="microseconds"
    )


def load_local_data(entity):
    path = DATA_DIR / f"{entity}.csv"

    with path.open(
        encoding="utf-8",
        newline=""
    ) as file:
        return list(csv.DictReader(file))


def initialize_orders():
    global ORDER_COUNT

    print(
        f"Downloading authoritative orders: "
        f"gs://{BUCKET}/{OBJECT}",
        flush=True
    )

    client = storage.Client()

    client.bucket(BUCKET).blob(OBJECT).download_to_filename(
        CSV_PATH
    )

    temporary_db = DB_PATH + ".building"

    if os.path.exists(temporary_db):
        os.remove(temporary_db)

    connection = sqlite3.connect(temporary_db)

    connection.execute("""
        CREATE TABLE orders (
            row_number INTEGER NOT NULL,
            order_timestamp TEXT NOT NULL,
            order_id TEXT NOT NULL,
            payload TEXT NOT NULL
        )
    """)

    required_columns = {
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "currency",
        "status",
        "created_at",
        "updated_at",
        "version"
    }

    batch = []

    with open(
        CSV_PATH,
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        missing = required_columns - set(
            reader.fieldnames or []
        )

        if missing:
            raise RuntimeError(
                f"Missing required order columns: "
                f"{sorted(missing)}"
            )

        for row_number, row in enumerate(reader):

            batch.append((
                row_number,
                timestamp_key(row["created_at"]),
                row["order_id"],
                json.dumps(
                    row,
                    separators=(",", ":")
                )
            ))

            if len(batch) >= 10000:
                connection.executemany(
                    "INSERT INTO orders VALUES (?, ?, ?, ?)",
                    batch
                )
                connection.commit()
                batch.clear()

    if batch:
        connection.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?)",
            batch
        )

    connection.execute("""
        CREATE INDEX idx_orders_timestamp
        ON orders(order_timestamp, order_id, row_number)
    """)

    ORDER_COUNT = connection.execute(
        "SELECT COUNT(*) FROM orders"
    ).fetchone()[0]

    connection.commit()
    connection.close()

    os.replace(temporary_db, DB_PATH)
    os.remove(CSV_PATH)

    print(
        f"Authoritative orders indexed: {ORDER_COUNT}",
        flush=True
    )


@app.on_event("startup")
def startup():

    DATA["customers"] = load_local_data("customers")
    DATA["products"] = load_local_data("products")

    initialize_orders()


@app.get("/")
def home():
    return {
        "service": "ecommerce-source-api",
        "status": "running",
        "version": "2.0.0"
    }


@app.get("/health")
def health():
    return {
        "status": "healthy",
        "record_counts": {
            "orders": ORDER_COUNT,
            "customers": len(DATA["customers"]),
            "products": len(DATA["products"])
        }
    }


@app.get("/api/v1/{entity}")
def get_records(
    entity: str,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    start_time: str = Query(default=None),
    end_time: str = Query(default=None)
):

    if entity not in ALLOWED_ENTITIES:
        raise HTTPException(
            status_code=404,
            detail="Unknown entity"
        )

    start = parse_timestamp(start_time)
    end = parse_timestamp(end_time)

    if start and end and start >= end:
        raise HTTPException(
            status_code=400,
            detail="start_time must be before end_time"
        )

    if entity == "orders":

        conditions = []
        parameters = []

        if start:
            conditions.append("order_timestamp >= ?")
            parameters.append(timestamp_key(start_time))

        if end:
            conditions.append("order_timestamp < ?")
            parameters.append(timestamp_key(end_time))

        where_clause = (
            " WHERE " + " AND ".join(conditions)
            if conditions else ""
        )

        with sqlite3.connect(DB_PATH) as connection:

            if conditions:
                total = connection.execute(
                    "SELECT COUNT(*) FROM orders"
                    + where_clause,
                    parameters
                ).fetchone()[0]
            else:
                total = ORDER_COUNT

            page = connection.execute(
                "SELECT payload FROM orders"
                + where_clause
                + " ORDER BY order_timestamp, "
                  "order_id, row_number "
                  "LIMIT ? OFFSET ?",
                parameters + [limit, offset]
            ).fetchall()

        records = [
            json.loads(record[0])
            for record in page
        ]

    else:

        if start or end:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Time filtering currently "
                    "supports orders only"
                )
            )

        total = len(DATA[entity])

        records = DATA[entity][
            offset:offset + limit
        ]

    return {
        "entity": entity,
        "total": total,
        "offset": offset,
        "limit": limit,
        "count": len(records),
        "next_offset": (
            offset + len(records)
            if offset + len(records) < total
            else None
        ),
        "data": records
    }
