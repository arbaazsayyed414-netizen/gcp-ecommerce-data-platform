import argparse
import csv
import json
from datetime import date

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType


PRODUCT_COLUMNS = [
    "product_id",
    "product_name",
    "category",
    "sku",
    "list_price",
    "currency",
    "stock_quantity",
    "version",
    "updated_at",
]


def main():
    parser = argparse.ArgumentParser()

    for arg in [
        "run-date",
        "input-path",
        "output-path",
        "quarantine-path",
        "metrics-path",
    ]:
        parser.add_argument(f"--{arg}", required=True)

    args = parser.parse_args()
    date.fromisoformat(args.run_date)

    spark = (
        SparkSession.builder
        .appName("ecommerce-product-transformation")
        .getOrCreate()
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    input_file = (args.input_path.rstrip("/") if args.input_path.rstrip("/").endswith("/products.csv") else args.input_path.rstrip("/") + "/products.csv")

    # STEP 1: Validate source schema
    first = spark.read.text(input_file).first()

    if first is None:
        raise RuntimeError("Product source file is empty")

    header = next(csv.reader([first["value"]]))

    if len(header) != len(set(header)):
        raise RuntimeError("Duplicate source columns")

    missing = set(PRODUCT_COLUMNS) - set(header)

    if missing:
        raise RuntimeError(
            f"SCHEMA CONTRACT FAILURE: {sorted(missing)}"
        )

    additive = sorted(set(header) - set(PRODUCT_COLUMNS))

    print(f"Additive columns detected: {additive}", flush=True)

    schema = StructType([
        StructField(name, StringType(), True)
        for name in header
    ] + [
        StructField("_corrupt_record", StringType(), True)
    ])

    raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option(
            "columnNameOfCorruptRecord",
            "_corrupt_record"
        )
        .schema(schema)
        .csv(input_file)
        .cache()
    )

    raw_count = raw.count()

    # STEP 2: Type conversion
    typed = (
        raw
        .withColumn(
            "unit_price",
            F.expr("try_cast(list_price AS DECIMAL(38,9))")
        )
        .withColumn(
            "stock_quantity_typed",
            F.expr("try_cast(stock_quantity AS BIGINT)")
        )
        .withColumn(
            "source_version",
            F.expr("try_cast(version AS BIGINT)")
        )
        .withColumn(
            "source_updated_at",
            F.expr("try_cast(updated_at AS TIMESTAMP)")
        )
    )

    # STEP 3: Data validation
    reject_reason = (
        F.when(
            F.col("_corrupt_record").isNotNull(),
            "MALFORMED_CSV"
        )
        .when(
            F.col("product_id").isNull()
            | (F.trim("product_id") == ""),
            "MISSING_PRODUCT_ID"
        )
        .when(
            F.col("unit_price").isNull()
            | (F.col("unit_price") < 0),
            "INVALID_UNIT_PRICE"
        )
        .when(
            F.col("currency").isNull()
            | ~F.col("currency").rlike("^[A-Z]{3}$"),
            "INVALID_CURRENCY"
        )
        .when(
            F.col("stock_quantity_typed").isNull()
            | (F.col("stock_quantity_typed") < 0),
            "INVALID_STOCK_QUANTITY"
        )
        .when(
            F.col("source_version").isNull()
            | (F.col("source_version") < 1),
            "INVALID_SOURCE_VERSION"
        )
        .when(
            F.col("source_updated_at").isNull(),
            "INVALID_SOURCE_UPDATED_AT"
        )
    )

    classified = (
        typed
        .withColumn("reject_reason", reject_reason)
        .cache()
    )

    rejected = classified.filter(
        F.col("reject_reason").isNotNull()
    )

    valid = classified.filter(
        F.col("reject_reason").isNull()
    )

    invalid_count = rejected.count()
    valid_count = valid.count()

    # STEP 4: Exact deduplication
    unique = valid.dropDuplicates(PRODUCT_COLUMNS)

    unique_count = unique.count()
    duplicate_count = valid_count - unique_count

    # STEP 5: Detect conflicting source versions
    conflicts = (
        unique
        .groupBy(
            "product_id",
            "source_version",
            "source_updated_at"
        )
        .count()
        .filter(F.col("count") > 1)
    )

    if conflicts.count():
        conflicts.show(10, truncate=False)
        raise RuntimeError("Conflicting product versions")

    # STEP 6: Select latest product version
    ordering = Window.partitionBy(
        "product_id"
    ).orderBy(
        F.col("source_version").desc(),
        F.col("source_updated_at").desc()
    )

    deduplicated = (
        unique
        .withColumn("rn", F.row_number().over(ordering))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .cache()
    )

    final_count = deduplicated.count()
    superseded_count = unique_count - final_count

    # STEP 7: Curated staging output
    output = deduplicated.select(
        "product_id",
        "product_name",
        "category",
        "sku",
        "unit_price",
        "currency",
        F.col("stock_quantity_typed").alias(
            "stock_quantity"
        ),
        "source_version",
        "source_updated_at"
    )

    metrics = {
        "run_date": args.run_date,
        "raw_count": raw_count,
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "duplicate_count": duplicate_count,
        "superseded_count": superseded_count,
        "final_unique_products": final_count,
        "additive_columns": additive,
    }

    assert raw_count == valid_count + invalid_count
    assert valid_count == (
        duplicate_count + superseded_count + final_count
    )

    print(json.dumps(metrics, indent=2), flush=True)

    # STEP 8: Immutable output paths
    (
        output.write
        .mode("errorifexists")
        .parquet(args.output_path)
    )

    (
        rejected.write
        .mode("errorifexists")
        .parquet(args.quarantine_path)
    )

    spark.createDataFrame(
        [(json.dumps(metrics),)],
        ["metrics_json"]
    ).coalesce(1).write.mode(
        "errorifexists"
    ).text(args.metrics_path)

    print("PRODUCT TRANSFORMATION SUCCESSFUL", flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
