import os

from fastapi import FastAPI, HTTPException

app = FastAPI()

# Track requests by offset.
request_counts = {}


@app.get("/health")
def health():

    return {"status": "healthy"}


@app.get("/api/v1/{entity}")
def get_records(
    entity: str,
    limit: int = 1000,
    offset: int = 0
):

    scenario = os.getenv(
        "TEST_SCENARIO",
        "normal"
    )

    total = 5000

    # Remember how many times each page
    # has been requested.
    request_counts[offset] = (
        request_counts.get(offset, 0) + 1
    )

    attempt = request_counts[offset]

    # Scenario 1:
    # Temporarily fail the second page.
    if (
        scenario == "transient_failure"
        and offset == 1000
        and attempt <= 2
    ):

        raise HTTPException(
            status_code=503,
            detail="Simulated temporary failure"
        )

    # Scenario 2:
    # Permanently fail the second page.
    if (
        scenario == "permanent_failure"
        and offset == 1000
    ):

        raise HTTPException(
            status_code=503,
            detail="Simulated permanent failure"
        )

    # Scenario 3:
    # Generate a duplicate ID.
    records = []

    end = min(offset + limit, total)

    for index in range(offset, end):

        record_id = index + 1

        if (
            scenario == "duplicate"
            and index == 1500
        ):

            record_id = 1500

        records.append(
            {
                "order_id": f"O{record_id:05d}",
                "customer_id": "C00001",
                "amount": 100.0
            }
        )

    # Scenario 4:
    # Skip one record.
    if (
        scenario == "missing_record"
        and offset == 1000
    ):

        records.pop()

    next_offset = (
        end if end < total else None
    )

    return {
        "entity": entity,
        "total": total,
        "data": records,
        "next_offset": next_offset
    }
