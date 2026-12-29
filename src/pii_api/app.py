import os
import uuid

from fastapi import FastAPI, HTTPException, Request
from google.cloud import bigquery
from google.auth.transport.requests import Request as GoogleRequest
from google.oauth2 import id_token

PROJECT = os.environ["GOOGLE_CLOUD_PROJECT"]
AUDIENCE = os.environ["PII_AUDIENCE"]

client = bigquery.Client(project=PROJECT)

app = FastAPI(title="Customer PII Lookup API")

VAULT = (
    f"{PROJECT}.ecommerce_dev_restricted."
    "customer_pii_vault"
)

AUDIT = (
    f"{PROJECT}.ecommerce_dev_restricted."
    "pii_lookup_audit"
)


def run_query(sql, parameters):
    config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    return client.query(
        sql,
        job_config=config
    ).result()


def get_caller(request):
    authorization = request.headers.get(
        "Authorization", ""
    )

    if not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=401,
            detail="Authentication required"
        )

    token = authorization.split(" ", 1)[1]

    try:
        claims = id_token.verify_oauth2_token(
            token,
            GoogleRequest(),
            audience=AUDIENCE
        )

        caller = claims.get("email") or claims["sub"]

    except Exception:
        raise HTTPException(
            status_code=401,
            detail="Invalid identity token"
        )

    allowed = {
        value.strip()
        for value in os.environ.get(
            "PII_ALLOWED_CALLERS", ""
        ).split(",")
        if value.strip()
    }

    if caller not in allowed:
        raise HTTPException(
            status_code=403,
            detail="Caller not authorized"
        )

    return caller


def write_audit(caller, token, outcome):
    sql = f"""
        INSERT INTO `{AUDIT}`
        (
            request_id,
            request_timestamp,
            caller_identity,
            customer_token,
            purpose,
            outcome
        )
        VALUES
        (
            @request_id,
            CURRENT_TIMESTAMP(),
            @caller,
            @token,
            'customer_support',
            @outcome
        )
    """

    run_query(
        sql,
        [
            bigquery.ScalarQueryParameter(
                "request_id",
                "STRING",
                str(uuid.uuid4())
            ),
            bigquery.ScalarQueryParameter(
                "caller", "STRING", caller
            ),
            bigquery.ScalarQueryParameter(
                "token", "STRING", token
            ),
            bigquery.ScalarQueryParameter(
                "outcome", "STRING", outcome
            ),
        ]
    )


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/v1/customers/{customer_token}")
def lookup_customer(
    customer_token: str,
    request: Request
):
    caller = get_caller(request)

    sql = f"""
        SELECT
            customer_token,
            customer_name,
            email,
            phone,
            address,
            city
        FROM `{VAULT}`
        WHERE customer_token = @token
        LIMIT 1
    """

    try:
        rows = list(
            run_query(
                sql,
                [
                    bigquery.ScalarQueryParameter(
                        "token",
                        "STRING",
                        customer_token
                    )
                ]
            )
        )

    except Exception:
        try:
            write_audit(
                caller,
                customer_token,
                "ERROR"
            )
        finally:
            raise HTTPException(
                status_code=503,
                detail="Lookup unavailable"
            )

    if not rows:
        write_audit(
            caller,
            customer_token,
            "NOT_FOUND"
        )

        raise HTTPException(
            status_code=404,
            detail="Customer not found"
        )

    # Do not return PII unless audit succeeds.
    write_audit(
        caller,
        customer_token,
        "SUCCESS"
    )

    return dict(rows[0])
