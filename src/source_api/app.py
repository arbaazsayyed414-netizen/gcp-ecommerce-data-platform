import csv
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


@app.get("/api/v1/{entity}")
def get_records(
    entity: str,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0)
):
    if entity not in ALLOWED_ENTITIES:
        raise HTTPException(
            status_code=404,
            detail="Unknown entity"
        )

    records = DATA[entity]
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
