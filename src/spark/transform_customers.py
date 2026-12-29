import argparse
import csv
import json
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)


CUSTOMER_COLUMNS = [
    "customer_id",
    "customer_name",
    "email",
    "phone",
    "address",
    "city",
    "registration_date",
    "version",
    "updated_at",
]


def log(title, message):
    print("=" * 72, flush=True)
    print(title, flush=True)
    print(message, flush=True)
    print("=" * 72, flush=True)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--run-date", required=True)
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--quarantine-path", required=True)
    parser.add_argument("--metrics-path", required=True)

    args = parser.parse_args()

    date.fromisoformat(args.run_date)

    spark = (
        SparkSession.builder
        .appName("ecommerce-customer-transformation")
        .getOrCreate()
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    input_file = f"{args.input_path}/customers.csv"

    log(
        "STEP 1 — READ CUSTOMER SOURCE",
        f"Business date: {args.run_date}\n"
        f"Input file: {input_file}\n"
        "Objective: Read customer snapshot "
        "using an explicit schema."
    )

    first = spark.read.text(input_file).first()

    if first is None:
        raise RuntimeError(
            f"Customer file is completely empty: {input_file}"
        )

    header = next(csv.reader([first["value"]]))

    if len(header) != len(set(header)):
        raise RuntimeError(
            f"Duplicate columns in customer header: {header}"
        )

    missing = set(CUSTOMER_COLUMNS) - set(header)

    if missing:
        raise RuntimeError(
            f"CUSTOMER SCHEMA CONTRACT FAILURE. "
            f"Missing required columns: {sorted(missing)}"
        )

    additive = sorted(
        set(header) - set(CUSTOMER_COLUMNS)
    )

    log(
        "STEP 2 — SCHEMA CONTRACT VALIDATION",
        f"Required columns: {CUSTOMER_COLUMNS}\n"
        f"Detected additive columns: {additive}\n"
        "Required fields are present. "
        "Additive fields are detected but not yet "
        "propagated into the curated dimension."
    )

    schema = StructType([
        StructField(name, StringType(), True)
        for name in header
    ] + [
        StructField(
            "_corrupt_record",
            StringType(),
            True
        )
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

    log(
        "STEP 3 — SOURCE VOLUME",
        f"Raw customer records: {raw_count}\n"
        "Header-only snapshots are treated as "
        "empty inputs, not as deletion instructions."
    )

    # Preserve the physical source column order.
    # The legacy BigQuery hash is based on JSON
    # representation of the complete source row.
    typed = (
        raw
        .withColumn(
            "registration_date_typed",
            F.expr(
                "try_cast(registration_date AS DATE)"
            )
        )
        .withColumn(
            "source_version",
            F.expr(
                "try_cast(version AS BIGINT)"
            )
        )
        .withColumn(
            "source_updated_at",
            F.expr(
                "try_cast(updated_at AS TIMESTAMP)"
            )
        )
    )

    reject_reason = (
        F.when(
            F.col("_corrupt_record").isNotNull(),
            F.lit("MALFORMED_CSV")
        )
        .when(
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == ""),
            F.lit("MISSING_CUSTOMER_ID")
        )
        .when(
            F.col("registration_date_typed").isNull(),
            F.lit("INVALID_REGISTRATION_DATE")
        )
        .when(
            F.col("source_version").isNull()
            | (F.col("source_version") < 1),
            F.lit("INVALID_SOURCE_VERSION")
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("INVALID_SOURCE_UPDATED_AT")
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

    log(
        "STEP 4 — CUSTOMER DATA VALIDATION",
        f"Valid rows: {valid_count}\n"
        f"Rejected rows: {invalid_count}\n"
        "Invalid records are quarantined "
        "rather than silently discarded."
    )

    # Exact duplicates can be collapsed.
    # Conflicting records with the same customer,
    # version and timestamp must not be resolved
    # arbitrarily.
    from pyspark.sql.window import Window

    business_columns = CUSTOMER_COLUMNS

    exact_unique = valid.dropDuplicates(
        business_columns
    )

    duplicate_count = (
        valid_count - exact_unique.count()
    )

    conflicts = (
        exact_unique
        .groupBy(
            "customer_id",
            "source_version",
            "source_updated_at"
        )
        .count()
        .filter(F.col("count") > 1)
    )

    conflict_count = conflicts.count()

    if conflict_count:
        conflicts.show(10, truncate=False)

        raise RuntimeError(
            f"Conflicting customer versions: "
            f"{conflict_count}. "
            "Failing batch instead of selecting "
            "an arbitrary record."
        )

    ordering = Window.partitionBy(
        "customer_id"
    ).orderBy(
        F.col("source_version").desc(),
        F.col("source_updated_at").desc()
    )

    deduplicated = (
        exact_unique
        .withColumn(
            "_row_number",
            F.row_number().over(ordering)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
        .cache()
    )

    dedup_count = deduplicated.count()

    superseded_count = (
        exact_unique.count() - dedup_count
    )

    log(
        "STEP 5 — DETERMINISTIC DEDUPLICATION",
        f"Exact duplicate rows removed: "
        f"{duplicate_count}\n"
        f"Superseded customer versions: "
        f"{superseded_count}\n"
        f"Final unique customers: {dedup_count}\n"
        "Ordering: highest source version, "
        "then latest source timestamp."
    )

    if raw_count != (
        invalid_count
        + duplicate_count
        + superseded_count
        + dedup_count
    ):
        raise RuntimeError(
            "Customer record reconciliation failed."
        )

    log(
        "STEP 6 — SOURCE RECONCILIATION",
        f"Raw: {raw_count}\n"
        f"Rejected: {invalid_count}\n"
        f"Exact duplicates: {duplicate_count}\n"
        f"Superseded versions: {superseded_count}\n"
        f"Final valid customers: {dedup_count}\n"
        "Raw = rejected + duplicates + "
        "superseded + final valid."
    )

    output = deduplicated.select(
        "customer_id",
        "customer_name",
        "email",
        "phone",
        "address",
        "city",
        F.col(
            "registration_date_typed"
        ).alias("registration_date"),
        "source_version",
        "source_updated_at",
    )

    log(
        "STEP 7 — WRITE SILVER PARQUET",
        f"Valid output: {args.output_path}\n"
        f"Quarantine: {args.quarantine_path}\n"
        "Existing paths will not be overwritten."
    )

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

    metrics = spark.createDataFrame(
        [(
            args.run_date,
            raw_count,
            invalid_count,
            duplicate_count,
            superseded_count,
            dedup_count,
            json.dumps(additive),
        )],
        [
            "logical_date",
            "raw_count",
            "invalid_count",
            "duplicate_count",
            "superseded_count",
            "final_valid_count",
            "additive_columns",
        ]
    )

    (
        metrics.write
        .mode("errorifexists")
        .json(args.metrics_path)
    )

    log(
        "STEP 8 — CUSTOMER TRANSFORMATION COMPLETED",
        f"Business date: {args.run_date}\n"
        f"Valid customers: {dedup_count}\n"
        f"Quarantined: {invalid_count}\n"
        f"Metrics: {args.metrics_path}\n"
        "Status: SUCCESS"
    )

    raw.unpersist()
    classified.unpersist()
    deduplicated.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
