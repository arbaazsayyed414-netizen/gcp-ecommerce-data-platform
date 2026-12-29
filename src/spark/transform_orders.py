import argparse
import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

parser = argparse.ArgumentParser()

parser.add_argument("--raw-bucket", required=True)
parser.add_argument("--processed-bucket", required=True)
parser.add_argument("--manifest-object", required=True)
parser.add_argument("--batch-id", required=True)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("ecommerce-orders-transformation")
    .getOrCreate()
)

spark.conf.set("spark.sql.session.timeZone", "UTC")


def read_gcs_text(bucket_name, object_name):
    from google.cloud import storage

    client = storage.Client()
    return (
        client.bucket(bucket_name)
        .blob(object_name)
        .download_as_bytes()
        .decode("utf-8-sig")
    )


def read_page_partition(uris):
    from google.cloud import storage

    client = storage.Client()

    for uri in uris:
        bucket_and_object = uri.removeprefix("gs://")
        bucket_name, object_name = bucket_and_object.split("/", 1)

        content = (
            client.bucket(bucket_name)
            .blob(object_name)
            .download_as_bytes()
            .decode("utf-8-sig")
        )

        yield content


manifest_uri = (
    f"gs://{args.raw_bucket}/{args.manifest_object}"
)

manifest_lines = [
    read_gcs_text(
        args.raw_bucket,
        args.manifest_object
    )
]

manifest_text = "\n".join(manifest_lines)

manifest = json.loads(manifest_text)

if manifest["status"] != "SUCCESS":
    raise RuntimeError("Unsuccessful manifest")

prefix = manifest_uri.rsplit("/", 1)[0]

# Verify the marker exists.
read_gcs_text(
    args.raw_bucket,
    args.manifest_object.rsplit("/", 1)[0] + "/_SUCCESS"
)

paths = [
    f"gs://{args.raw_bucket}/{page['object']}"
    for page in manifest["pages"]
    if page["records"] > 0
]

if not paths:
    raise RuntimeError("No records in selected extraction")

page_rdd = (
    spark.sparkContext
    .parallelize(
        paths,
        min(
            len(paths),
            max(1, spark.sparkContext.defaultParallelism)
        )
    )
    .mapPartitions(read_page_partition)
)

pages = (
    spark.read
    .option("multiLine", "true")
    .json(page_rdd)
)

# Support a top-level record or common API envelopes.
records = None

for name in ("data", "records", "results"):
    if name not in pages.columns:
        continue

    dtype = pages.schema[name].dataType

    if isinstance(dtype, ArrayType):
        records = pages.select(
            F.explode(F.col(name)).alias("record")
        ).select("record.*")
        break

    if isinstance(dtype, StructType):
        for nested in ("data", "records", "results"):
            if nested in dtype.names and isinstance(
                dtype[nested].dataType, ArrayType
            ):
                records = pages.select(
                    F.explode(
                        F.col(f"{name}.{nested}")
                    ).alias("record")
                ).select("record.*")
                break

    if records is not None:
        break

# Spark's JSON reader may flatten a top-level JSON array.
if records is None and "order_id" in pages.columns:
    records = pages

if records is None:
    raise RuntimeError(
        f"Unsupported API schema: {pages.schema.simpleString()}"
    )

source_columns = records.columns

def source_col(*names):
    available = [F.col(n) for n in names if n in source_columns]

    if not available:
        return F.lit(None).cast("string")

    return F.coalesce(*[
        c.cast("string") for c in available
    ])

typed = records.select(
    source_col("order_id").alias("order_id"),
    source_col("customer_id").alias("customer_id"),
    source_col("product_id").alias("product_id"),
    source_col("quantity").alias("quantity_raw"),
    source_col("unit_price", "price").alias("unit_price_raw"),
    source_col("order_amount", "total_amount", "amount").alias("total_amount_raw"),
    source_col("currency").alias("currency"),
    source_col("status", "order_status").alias("order_status"),
    source_col("order_timestamp", "created_at", "order_date").alias("created_raw"),
    source_col("updated_at", "modified_at").alias("updated_raw"),
    F.coalesce(source_col("version", "revision"), F.lit("1")).alias("version_raw"),
    source_col("source", "order_source").alias("source"),
    F.to_json(F.struct("*")).alias("source_payload")
)

typed = (
    typed
    .withColumn("quantity", F.expr("try_cast(quantity_raw AS INT)"))
    .withColumn("unit_price", F.expr(
        "try_cast(unit_price_raw AS DECIMAL(18,2))"
    ))
    .withColumn("total_amount", F.expr(
        "try_cast(total_amount_raw AS DECIMAL(18,2))"
    ))
    .withColumn("source_version", F.expr(
        "try_cast(version_raw AS BIGINT)"
    ))
    .withColumn("order_timestamp", F.expr(
        "try_cast(created_raw AS TIMESTAMP)"
    ))
    .withColumn("source_updated_at", F.expr(
        "try_cast(updated_raw AS TIMESTAMP)"
    ))
    .withColumn(
        "record_hash",
        F.sha2("source_payload", 256)
    )
)

typed = typed.withColumn(
    "rejection_reason",
    F.concat_ws(
        ";",
        F.when(
            F.col("order_id").isNull()
            | (F.trim("order_id") == ""),
            "INVALID_ORDER_ID"
        ),
        F.when(
            F.col("customer_id").isNull()
            | (F.trim("customer_id") == ""),
            "INVALID_CUSTOMER_ID"
        ),
        F.when(
            F.col("quantity").isNull()
            | (F.col("quantity") <= 0),
            "INVALID_QUANTITY"
        ),
        F.when(
            F.col("unit_price").isNull()
            | (F.col("unit_price") < 0),
            "INVALID_UNIT_PRICE"
        ),
        F.when(
            F.col("order_timestamp").isNull(),
            "INVALID_ORDER_TIMESTAMP"
        ),
        F.when(
            F.col("source_version").isNull(),
            "INVALID_VERSION"
        )
    )
)

typed.cache()

invalid = typed.filter(F.length("rejection_reason") > 0)
valid = typed.filter(F.length("rejection_reason") == 0)

window = Window.partitionBy("order_id").orderBy(
    F.col("source_version").desc_nulls_last(),
    F.col("source_updated_at").desc_nulls_last(),
    F.col("record_hash").desc()
)

dedup = (
    valid.withColumn("rn", F.row_number().over(window))
    .filter("rn = 1")
    .drop("rn")
)

output = dedup.select(
    "order_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "total_amount",
    "currency",
    "order_status",
    "order_timestamp",
    "source_updated_at",
    "source_version",
    "source",
    "source_payload",
    "record_hash",
    F.to_date("order_timestamp").alias("order_date"),
    F.lit(args.batch_id).alias("batch_id"),
    F.current_timestamp().alias("processed_at")
)

parsed_count = typed.count()
valid_count = valid.count()
invalid_count = invalid.count()
output_count = output.count()
expected_count = manifest["total_records_including_duplicates"]

metrics = {
    "batch_id": args.batch_id,
    "manifest_records": expected_count,
    "parsed_records": parsed_count,
    "valid_before_deduplication": valid_count,
    "invalid_records": invalid_count,
    "deduplicated_records": output_count,
    "duplicates_removed": valid_count - output_count
}

print("ORDERS_METRICS=" + json.dumps(metrics))

if parsed_count != expected_count:
    raise RuntimeError("Manifest reconciliation failed")

if parsed_count != valid_count + invalid_count:
    raise RuntimeError("Validation reconciliation failed")

root = (
    f"gs://{args.processed_bucket}/"
    f"orders/batch_id={args.batch_id}"
)

output.write.mode("overwrite").parquet(f"{root}/valid")
invalid.write.mode("overwrite").parquet(f"{root}/quarantine")

# Spark writes metrics as a single JSON data file.
spark.createDataFrame([metrics]).coalesce(1).write.mode(
    "overwrite"
).json(f"{root}/metrics")

print("ORDERS_TRANSFORMATION_SUCCESS")
print(json.dumps(metrics, indent=2))

spark.stop()
