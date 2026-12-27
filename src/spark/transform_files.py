import argparse
import csv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


ITEM_COLUMNS = [
    "order_id",
    "item_id",
    "product_id",
    "quantity",
    "unit_price",
    "currency",
    "version",
    "updated_at"
]

FX_COLUMNS = [
    "rate_date",
    "currency",
    "rate_to_usd",
    "source"
]


def get_header(spark, path):
    first = spark.read.text(path).first()

    if first is None:
        raise ValueError(f"Empty source file: {path}")

    return next(csv.reader([first["value"]]))


def validate_header(actual, expected, name):
    missing = set(expected) - set(actual)

    if missing:
        raise ValueError(
            f"SCHEMA CONTRACT FAILURE: {name}. "
            f"Missing required columns: {sorted(missing)}. "
            f"Actual header: {actual}"
        )

    extra = set(actual) - set(expected)

    if extra:
        print(
            f"ADDITIVE SCHEMA CHANGE: {name}: "
            f"{sorted(extra)}"
        )


def read_csv(spark, path, expected, name):
    header = get_header(spark, path)

    validate_header(header, expected, name)

    schema = StructType([
        StructField(column, StringType(), True)
        for column in header
    ] + [
        StructField("_corrupt_record", StringType(), True)
    ])

    df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(path)
    )

    return df.select(
        *expected,
        "_corrupt_record"
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--run-date", required=True)
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--quarantine-path", required=True)

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("ecommerce-file-transformation")
        .getOrCreate()
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    print("================================")
    print("E-COMMERCE SPARK TRANSFORMATION")
    print("Logical date:", args.run_date)
    print("Input:", args.input_path)
    print("================================")

    items = read_csv(
        spark,
        f"{args.input_path}/items.csv",
        ITEM_COLUMNS,
        "items"
    )

    fx = read_csv(
        spark,
        f"{args.input_path}/fx_rates.csv",
        FX_COLUMNS,
        "fx_rates"
    )

    # Persist because the same source is used for
    # validation, quarantine and transformation.
    items = items.cache()
    fx = fx.cache()

    typed_items = (
        items
        .withColumn(
            "quantity_num",
            F.expr("try_cast(quantity AS INT)")
        )
        .withColumn(
            "unit_price_num",
            F.expr(
                "try_cast(unit_price AS DECIMAL(18,2))"
            )
        )
        .withColumn(
            "version_num",
            F.expr("try_cast(version AS INT)")
        )
        .withColumn(
            "updated_ts",
            F.expr("try_cast(updated_at AS TIMESTAMP)")
        )
    )

    validation_error = (
        F.when(
            F.col("_corrupt_record").isNotNull(),
            F.lit("MALFORMED_CSV")
        )
        .when(
            F.col("order_id").isNull()
            | F.col("item_id").isNull()
            | F.col("product_id").isNull(),
            F.lit("MISSING_BUSINESS_KEY")
        )
        .when(
            F.col("quantity_num").isNull()
            | (F.col("quantity_num") <= 0),
            F.lit("INVALID_QUANTITY")
        )
        .when(
            F.col("unit_price_num").isNull()
            | (F.col("unit_price_num") < 0),
            F.lit("INVALID_PRICE")
        )
        .when(
            ~F.col("currency").isin(
                "USD", "EUR", "GBP", "INR"
            )
            | F.col("currency").isNull(),
            F.lit("INVALID_CURRENCY")
        )
        .when(
            F.col("version_num").isNull()
            | (F.col("version_num") < 1),
            F.lit("INVALID_VERSION")
        )
        .when(
            F.col("updated_ts").isNull(),
            F.lit("INVALID_UPDATED_AT")
        )
    )

    classified = (
        typed_items
        .withColumn("reject_reason", validation_error)
        .withColumn("logical_date", F.lit(args.run_date))
        .cache()
    )

    rejected = classified.filter(
        F.col("reject_reason").isNotNull()
    )

    valid = classified.filter(
        F.col("reject_reason").isNull()
    )

    # Deduplicate within the current batch by retaining
    # the highest version, then latest update timestamp.
    from pyspark.sql.window import Window

    window = Window.partitionBy(
        "order_id", "item_id"
    ).orderBy(
        F.col("version_num").desc(),
        F.col("updated_ts").desc()
    )

    deduplicated = (
        valid
        .withColumn(
            "row_rank",
            F.row_number().over(window)
        )
        .filter(F.col("row_rank") == 1)
        .drop("row_rank")
    )

    typed_fx = (
        fx
        .filter(F.col("_corrupt_record").isNull())
        .withColumn(
            "rate_num",
            F.expr(
                "try_cast(rate_to_usd AS DECIMAL(18,6))"
            )
        )
        .filter(
            F.col("rate_num").isNotNull()
            & (F.col("rate_num") > 0)
        )
        .select(
            "currency",
            "rate_num"
        )
    )

    # Fail rather than silently multiply records if
    # there are duplicate currency rates in this bundle.
    duplicate_fx = (
        typed_fx
        .groupBy("currency")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_fx:
        raise ValueError(
            "DATA QUALITY FAILURE: duplicate FX currency"
        )

    enriched = (
        deduplicated
        .join(
            F.broadcast(typed_fx),
            on="currency",
            how="left"
        )
        .withColumn(
            "amount_local",
            (
                F.col("quantity_num")
                * F.col("unit_price_num")
            ).cast("decimal(20,2)")
        )
        .withColumn(
            "amount_usd",
            (
                F.col("quantity_num")
                * F.col("unit_price_num")
                * F.col("rate_num")
            ).cast("decimal(20,2)")
        )
        .withColumn(
            "processing_timestamp",
            F.current_timestamp()
        )
    )

    # Missing FX is a rejection, not a zero-value sale.
    missing_fx = (
        enriched
        .filter(F.col("rate_num").isNull())
        .withColumn(
            "reject_reason",
            F.lit("MISSING_FX_RATE")
        )
    )

    final_valid = enriched.filter(
        F.col("rate_num").isNotNull()
    )

    quarantine = rejected.unionByName(
        missing_fx,
        allowMissingColumns=True
    )

    raw_count = items.count()
    invalid_count = rejected.count()
    valid_before_dedup = valid.count()
    dedup_count = deduplicated.count()
    final_count = final_valid.count()
    missing_fx_count = missing_fx.count()

    duplicate_count = valid_before_dedup - dedup_count

    print("========== DATA QUALITY METRICS ==========")
    print(f"Raw rows:              {raw_count}")
    print(f"Invalid rows:          {invalid_count}")
    print(f"Duplicate rows:        {duplicate_count}")
    print(f"Missing FX rows:       {missing_fx_count}")
    print(f"Final valid rows:      {final_count}")

    assert raw_count == (
        invalid_count
        + duplicate_count
        + missing_fx_count
        + final_count
    ), "RECONCILIATION FAILURE"

    print("RECONCILIATION PASSED")

    # A deterministic output path is supplied by the caller.
    # Existing paths are not silently overwritten.
    (
        final_valid
        .write
        .mode("errorifexists")
        .parquet(args.output_path)
    )

    (
        quarantine
        .write
        .mode("errorifexists")
        .parquet(args.quarantine_path)
    )

    metrics = spark.createDataFrame(
        [(
            args.run_date,
            raw_count,
            invalid_count,
            duplicate_count,
            missing_fx_count,
            final_count
        )],
        [
            "logical_date",
            "raw_count",
            "invalid_count",
            "duplicate_count",
            "missing_fx_count",
            "final_count"
        ]
    )

    metrics.show(truncate=False)

    print("TRANSFORMATION COMPLETED")
    print("Processed:", args.output_path)
    print("Quarantine:", args.quarantine_path)

    spark.stop()


if __name__ == "__main__":
    main()
