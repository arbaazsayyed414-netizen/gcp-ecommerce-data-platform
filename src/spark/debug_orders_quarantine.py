import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()

parser.add_argument("--processed-bucket", required=True)
parser.add_argument("--batch-id", required=True)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("orders-quarantine-debug")
    .getOrCreate()
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

path = (
    f"gs://{args.processed_bucket}/orders/"
    f"batch_id={args.batch_id}/quarantine/"
)

df = spark.read.parquet(path)

print("=========================================")
print("QUARANTINE SCHEMA")
print("=========================================")

df.printSchema()

print("COLUMN NAMES:", df.columns)

print("TOTAL QUARANTINED:", df.count())

print("=========================================")
print("REJECTION REASON COUNTS")
print("=========================================")

reason_columns = [
    c for c in df.columns
    if "reason" in c.lower()
    or "reject" in c.lower()
    or "error" in c.lower()
]

for column in reason_columns:
    print("REASON COLUMN:", column)

    (
        df.groupBy(column)
        .count()
        .orderBy(F.desc("count"))
        .show(30, truncate=False)
    )

if not reason_columns:
    print("NO EXPLICIT REJECTION COLUMN FOUND")

print("=========================================")
print("NULL COUNTS FOR REQUIRED FIELDS")
print("=========================================")

required_columns = [
    c for c in [
        "order_id",
        "customer_id",
        "quantity_raw",
        "unit_price_raw",
        "created_raw",
        "updated_raw",
        "version_raw",
        "quantity",
        "unit_price",
        "order_timestamp",
        "source_updated_at",
        "source_version"
    ]
    if c in df.columns
]

for column in required_columns:
    null_count = df.filter(
        F.col(column).isNull()
    ).count()

    print(f"{column}: null_count={null_count}")

print("=========================================")
print("SAFE SAMPLE")
print("=========================================")

safe_columns = [
    c for c in [
        "order_id",
        "quantity_raw",
        "unit_price_raw",
        "created_raw",
        "updated_raw",
        "version_raw",
        "quantity",
        "unit_price",
        "order_timestamp",
        "source_updated_at",
        "source_version",
        "rejection_reason",
        "rejection_reasons"
    ]
    if c in df.columns
]

if safe_columns:
    df.select(*safe_columns).show(
        5,
        truncate=False
    )

spark.stop()
