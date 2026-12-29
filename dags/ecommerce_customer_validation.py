from datetime import datetime, timezone
import hashlib

from airflow import DAG
from airflow.operators.python import PythonOperator

# Import production functions only during task execution,
# never while Airflow is discovering DAGs.

def run_customer_step(function_name, **context):
    from importlib import import_module

    module = import_module("ecommerce_daily")
    function = getattr(module, function_name)

    print("Executing existing production function:", function_name)

    return function(**context)


def transform_customers(**context):
    return run_customer_step(
        "transform_customers",
        **context
    )


def load_customers_staging(**context):
    return run_customer_step(
        "load_customers_staging",
        **context
    )


def merge_dim_customers(**context):
    return run_customer_step(
        "merge_dim_customers",
        **context
    )


PROJECT = "ecommerce-de-assessment"
RAW = f"{PROJECT}-ecommerce-dev-raw"


def prepare_test_input(**context):
    run_id = context["dag_run"].run_id

    digest = hashlib.sha256(
        run_id.encode("utf-8")
    ).hexdigest()[:16]

    batch_id = f"cust-e2e-{digest}"

    print("=" * 65)
    print("CONTROLLED CUSTOMER AIRFLOW VALIDATION")
    print("=" * 65)
    print("Source: existing reference customers.csv")
    print("Expected source rows: 200000")
    print("Business date: 2026-10-27")
    print("Batch ID:", batch_id)
    print("Production daily DAG: NOT USED")
    print("Hourly DAG: NOT USED")
    print("Expected dimension changes: 0")

    return {
        "run_date": "2026-10-27",
        "batch_id": batch_id,
        "input_path": f"gs://{RAW}/reference",
        "customer_source_rows": 200000,
    }


with DAG(
    dag_id="ecommerce_customer_validation",
    description=(
        "Controlled end-to-end customer snapshot validation "
        "using existing production customer functions"
    ),
    start_date=datetime(2026, 10, 27, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 0,
    },
    tags=[
        "ecommerce",
        "validation",
        "customers",
        "scd2",
    ],
) as dag:

    prepare = PythonOperator(
        task_id="validate_manifest",
        python_callable=prepare_test_input,
    )

    transform = PythonOperator(
        task_id="transform_customers_spark",
        python_callable=transform_customers,
    )

    load = PythonOperator(
        task_id="load_customers_staging",
        python_callable=load_customers_staging,
    )

    merge = PythonOperator(
        task_id="merge_dim_customers",
        python_callable=merge_dim_customers,
    )

    prepare >> transform >> load >> merge
