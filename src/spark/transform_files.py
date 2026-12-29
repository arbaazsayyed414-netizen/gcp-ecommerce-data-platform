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
    parser.add_argument("--fx-output-path", required=True)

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

    # --------------------------------------------------
    # FX REFERENCE DATA VALIDATION
    # --------------------------------------------------
    print("=" * 70)
    print("FX REFERENCE DATA VALIDATION STARTED")
    print("Objective: Validate exchange rates and preserve them")
    print("           as a reusable curated reference dataset.")
    print("=" * 70)

    typed_fx_full = (
        fx
        .select(
            F.expr(
                "try_cast(rate_date AS DATE)"
            ).alias("rate_date"),
            F.col("currency"),
            F.expr(
                "try_cast(rate_to_usd AS DECIMAL(18,6))"
            ).alias("rate_num"),
            F.col("source"),
            F.col("_corrupt_record")
        )
        .cache()
    )

    invalid_fx_count = (
        typed_fx_full
        .filter(
            F.col("_corrupt_record").isNotNull()
            | F.col("rate_date").isNull()
            | F.col("currency").isNull()
            | (~F.col("currency").rlike("^[A-Z]{3}$"))
            | F.col("rate_num").isNull()
            | (F.col("rate_num") <= 0)
        )
        .count()
    )

    print("Invalid FX reference rows:", invalid_fx_count)

    if invalid_fx_count > 0:
        raise ValueError(
            "DATA QUALITY FAILURE: "
            f"{invalid_fx_count} invalid FX reference rows"
        )

    valid_fx_reference = (
        typed_fx_full
        .drop("_corrupt_record")
        .cache()
    )

    fx_reference_count = valid_fx_reference.count()

    if fx_reference_count == 0:
        raise ValueError(
            "DATA QUALITY FAILURE: FX reference is empty"
        )

    print("Valid FX reference rows:", fx_reference_count)
    print("FX reference schema:")

    valid_fx_reference.printSchema()

    # Preserve the existing broadcast join contract.
    # Items require only currency and rate_num.
    typed_fx = (
        valid_fx_reference
        .select(
            "currency",
            "rate_num"
        )
    )

    print("FX REFERENCE DATA VALIDATION COMPLETED")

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

    # --------------------------------------------------
    # PERSIST VALIDATED FX REFERENCE DATA
    # --------------------------------------------------
    print("=" * 70)
    print("WRITING VALIDATED FX REFERENCE PARQUET")
    print("Business key: rate_date + currency")
    print("Rows:", fx_reference_count)
    print("Output:", args.fx_output_path)
    print("=" * 70)

    fx_output = (
        valid_fx_reference
        .select(
            "rate_date",
            "currency",
            F.col("rate_num").alias("rate_to_usd"),
            "source"
        )
    )

    (
        fx_output
        .write
        .mode("errorifexists")
        .parquet(args.fx_output_path)
    )

    print("FX PARQUET WRITE COMPLETED")
    print("FX output schema:")

    fx_output.printSchema()

    fx_output.show(10, truncate=False)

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
    print("FX reference:", args.fx_output_path)
    print("FX reference records:", fx_reference_count)

    spark.stop()


if __name__ == "__main__":
    main()
