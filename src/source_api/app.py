import csv
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query


app = FastAPI(
    title="Ecommerce Source API",
    description="Synthetic operational data source",
    version="1.0.0"
)

DATA_DIR = Path(__file__).parent / "data"

ALLOWED_ENTITIES = {
    "customers",
    "products",
    "orders"
}

DATA = {}


def load_data(entity: str):
    file_path = DATA_DIR / f"{entity}.csv"

    if not file_path.exists():
        raise RuntimeError(f"Missing source file: {file_path}")

    with file_path.open(
        encoding="utf-8",
        newline=""
    ) as file:
        return list(csv.DictReader(file))


@app.on_event("startup")
def startup():
    for entity in ALLOWED_ENTITIES:
        DATA[entity] = load_data(entity)


@app.get("/")
def home():
    return {
        "service": "ecommerce-source-api",
        "status": "running",
        "documentation": "/docs"
    }


@app.get("/health")
def health():
    return {
        "status": "healthy",
        "record_counts": {
            entity: len(records)
            for entity, records in DATA.items()
        }
    }



def parse_timestamp(value):
    if not value:
        return None

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        return parsed.astimezone(timezone.utc)

    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid timestamp: {value}"
        )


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

    records = DATA[entity]

    if start_time or end_time:
        if entity != "orders":
            raise HTTPException(
                status_code=400,
                detail="Time filtering currently supports orders only"
            )

        start = parse_timestamp(start_time)
        end = parse_timestamp(end_time)

        if start and end and start >= end:
            raise HTTPException(
                status_code=400,
                detail="start_time must be before end_time"
            )

        records = [
            row for row in records
            if (
                (start is None or parse_timestamp(
                    row["order_timestamp"]
                ) >= start)
                and
                (end is None or parse_timestamp(
                    row["order_timestamp"]
                ) < end)
            )
        ]

    total = len(records)

    page = records[offset:offset + limit]

    return {
        "entity": entity,
        "total": total,
        "offset": offset,
        "limit": limit,
        "count": len(page),
        "next_offset": (
            offset + len(page)
            if offset + len(page) < total
            else None
        ),
        "data": page
    }
