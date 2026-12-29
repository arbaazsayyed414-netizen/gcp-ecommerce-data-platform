import argparse
import csv
import hashlib
import json
import random
import tempfile

from datetime import date, timedelta
from pathlib import Path


CURRENCIES = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "INR": 0.012
}


def sha256(path):
    digest = hashlib.sha256()

    with open(path, "rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024), b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def write_csv(path, fields, rows):
    count = 0

    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields,
            extrasaction="ignore"
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row)
            count += 1

    return count


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as file:
        yield from csv.DictReader(file)


def download_source(args, filename, directory):
    if args.source_dir:
        return Path(args.source_dir) / filename

    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(args.source_bucket)

    destination = directory / filename

    bucket.blob(
        f"reference/{filename}"
    ).download_to_filename(str(destination))

    return destination


def upload_file(bucket, source, destination, digest):
    from google.api_core.exceptions import PreconditionFailed

    blob = bucket.blob(destination)

    try:
        blob.metadata = {"sha256": digest}
        blob.upload_from_filename(
            str(source),
            if_generation_match=0
        )
        return "CREATED"

    except PreconditionFailed:
        existing = bucket.get_blob(destination)

        if (
            existing is None
            or existing.metadata is None
            or existing.metadata.get("sha256") != digest
        ):
            raise RuntimeError(
                f"Conflicting immutable object: {destination}"
            )

        return "ALREADY_EXISTS"


def customer_rows(path, run_date, rng, scenario):
    """Emit all eligible customers as a full snapshot."""

    for row in read_csv(path):

        updated = date.fromisoformat(
            row["updated_at"][:10]
        )

        if updated > run_date:
            continue

        if scenario == "daily":

            key = hashlib.sha256(
                (
                    row["customer_id"]
                    + ":"
                    + run_date.isoformat()
                ).encode("utf-8")
            ).hexdigest()

            if int(key[:8], 16) % 200 == 0:

                row["city"] = rng.choice([
                    "Mumbai",
                    "Pune",
                    "Delhi",
                    "Bengaluru",
                    "Chennai"
                ])

                row["version"] = str(
                    int(row["version"]) + 1
                )

                row["updated_at"] = (
                    run_date.isoformat()
                    + "T06:00:00Z"
                )

        yield row


def product_rows(path):
    yield from read_csv(path)


def item_rows(
    path,
    run_date,
    rng,
    scenario,
    late_days
):
    for order in read_csv(path):
        order_date = date.fromisoformat(
            order["created_at"][:10]
        )

        age = (run_date - order_date).days

        if scenario == "bootstrap":
            if order_date != run_date:
                continue

        elif scenario == "daily":
            if not 1 <= age <= late_days:
                continue

            # Approximately 10% of historical orders
            # in the correction window receive a new version.
            if rng.random() >= 0.10:
                continue

        else:
            raise ValueError(f"Unknown scenario: {scenario}")

        quantity = int(order["quantity"])
        price = float(order["unit_price"])
        version = int(order["version"])

        if scenario == "daily":
            quantity = max(
                1,
                quantity + rng.choice([-1, 1])
            )
            version += 1

        yield {
            "order_id": order["order_id"],
            "item_id": order["order_id"] + "-001",
            "product_id": order["product_id"],
            "quantity": quantity,
            "unit_price": f"{price:.2f}",
            "currency": order["currency"],
            "version": version,
            "updated_at": (
                order["updated_at"]
                if scenario == "bootstrap"
                else f"{run_date.isoformat()}T08:00:00Z"
            )
        }


def fx_rows(run_date, rng):
    for currency, base_rate in CURRENCIES.items():
        rate = base_rate

        if currency != "USD":
            rate *= rng.uniform(0.98, 1.02)

        yield {
            "rate_date": run_date.isoformat(),
            "currency": currency,
            "rate_to_usd": f"{rate:.6f}",
            "source": "SYNTHETIC"
        }



def reuse_completed_bundle(args):
    """Verify and reuse an existing immutable GCS bundle."""

    if not args.target_bucket:
        return False

    import hashlib
    import json
    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(args.target_bucket)

    prefix = (
        f"source_files/scenario={args.scenario}/"
        f"run_date={args.run_date}"
    )

    marker = bucket.blob(f"{prefix}/_SUCCESS")

    if not marker.exists():
        return False

    manifest_blob = bucket.blob(
        f"{prefix}/manifest.json"
    )

    if not manifest_blob.exists():
        raise RuntimeError(
            "SUCCESS marker exists but manifest is missing"
        )

    manifest_bytes = manifest_blob.download_as_bytes()
    manifest = json.loads(manifest_bytes)

    if manifest.get("run_date") != args.run_date:
        raise RuntimeError("Existing manifest run_date mismatch")

    if manifest.get("scenario") != args.scenario:
        raise RuntimeError("Existing manifest scenario mismatch")

    marker_bytes = marker.download_as_bytes()

    if marker_bytes.strip():
        marker_data = json.loads(marker_bytes)

        if marker_data.get("status") != "SUCCESS":
            raise RuntimeError("Invalid success marker")

        expected = marker_data.get("manifest_sha256")
        actual = hashlib.sha256(manifest_bytes).hexdigest()

        if not expected or expected != actual:
            raise RuntimeError("Manifest checksum mismatch")

    else:
        print("Legacy empty success marker: verifying files")

    files = manifest.get("files", [])

    if not files:
        raise RuntimeError("Existing manifest contains no files")

    required = {"items.csv", "customers.csv", "fx_rates.csv"}

    if args.scenario == "daily":
        names = {entry["name"] for entry in files}
        if not required.issubset(names):
            raise RuntimeError(
                f"Missing required files: {required - names}"
            )

    for entry in files:
        name = entry["name"]

        if "/" in name or name.startswith("."):
            raise RuntimeError(f"Unsafe filename: {name}")

        blob = bucket.blob(f"{prefix}/{name}")

        if not blob.exists():
            raise RuntimeError(f"Missing existing file: {name}")

        payload = blob.download_as_bytes()

        actual_hash = hashlib.sha256(payload).hexdigest()
        actual_size = len(payload)

        if actual_hash != entry["sha256"]:
            raise RuntimeError(
                f"Checksum mismatch: {name}"
            )

        if actual_size != entry["bytes"]:
            raise RuntimeError(
                f"Size mismatch: {name}"
            )

        print(
            f"VERIFIED {name}: "
            f"{actual_size} bytes | {actual_hash}"
        )

    print(f"REUSING VERIFIED BUNDLE: {prefix}")

    return True


def build_bundle(args):
    if reuse_completed_bundle(args):
        print("Idempotent retry completed successfully")
        return

    run_date = date.fromisoformat(args.run_date)

    rng = random.Random(
        f"{args.seed}:{run_date}:{args.scenario}"
    )

    prefix = (
        f"source_files/"
        f"scenario={args.scenario}/"
        f"run_date={run_date.isoformat()}"
    )

    with tempfile.TemporaryDirectory() as tmp:
        root_directory = Path(tmp)
        source_directory = root_directory / "input"
        directory = root_directory / "output"
        source_directory.mkdir(parents=True, exist_ok=True)
        directory.mkdir(parents=True, exist_ok=True)

        customers = download_source(args, "customers.csv", source_directory)

        products = download_source(args, "products.csv", source_directory)

        orders = download_source(args, "orders.csv", source_directory)

        jobs = []

        customer_fields = [
            "customer_id",
            "customer_name",
            "email",
            "phone",
            "address",
            "city",
            "registration_date",
            "version",
            "updated_at"
        ]

        item_fields = [
            "order_id",
            "item_id",
            "product_id",
            "quantity",
            "unit_price",
            "currency",
            "version",
            "updated_at"
        ]

        if args.schema_drift == "additive":
            customer_fields.append("loyalty_tier")

        if args.schema_drift == "breaking":
            item_fields[
                item_fields.index("unit_price")
            ] = "price"

        def transformed_customers():
            for row in customer_rows(
                customers, run_date, rng, args.scenario
            ):
                if args.schema_drift == "additive":
                    row["loyalty_tier"] = "SILVER"

                yield row

        def transformed_items():
            for row in item_rows(
                orders,
                run_date,
                rng,
                args.scenario,
                args.late_days
            ):
                if args.schema_drift == "breaking":
                    row["price"] = row.pop("unit_price")

                yield row

        jobs.append((
            "customers.csv",
            customer_fields,
            transformed_customers()
        ))

        jobs.append((
            "items.csv",
            item_fields,
            transformed_items()
        ))

        jobs.append((
            "fx_rates.csv",
            [
                "rate_date",
                "currency",
                "rate_to_usd",
                "source"
            ],
            fx_rows(run_date, rng)
        ))

        # Weekly snapshot on Sunday.
        # Bootstrap always publishes products.
        if (
            args.scenario == "bootstrap"
            or run_date.weekday() == 6
        ):
            jobs.append((
                "products.csv",
                [
                    "product_id",
                    "product_name",
                    "category",
                    "sku",
                    "list_price",
                    "currency",
                    "stock_quantity",
                    "version",
                    "updated_at"
                ],
                product_rows(products)
            ))

        manifest = {
            "run_date": run_date.isoformat(),
            "scenario": args.scenario,
            "schema_drift": args.schema_drift,
            "late_days": args.late_days,
            "files": []
        }

        generated = []

        for filename, fields, rows in jobs:
            path = directory / filename

            count = write_csv(path, fields, rows)

            # Inject one malformed-width record into items
            # for downstream parser/quarantine testing.
            if (
                filename == "items.csv"
                and args.inject_malformed
            ):
                with path.open("a", encoding="utf-8") as f:
                    f.write("MALFORMED,RECORD,ONLY\n")

            digest = sha256(path)

            manifest["files"].append({
                "name": filename,
                "rows_before_fault_injection": count,
                "sha256": digest,
                "bytes": path.stat().st_size
            })

            generated.append((filename, path, digest))

        manifest_path = directory / "manifest.json"

        manifest_path.write_text(
            json.dumps(
                manifest,
                indent=2,
                sort_keys=True
            ),
            encoding="utf-8"
        )

        marker_path = directory / "_SUCCESS"
        marker_payload = {
            "status": "SUCCESS",
            "run_date": run_date.isoformat(),
            "scenario": args.scenario,
            "manifest_sha256": sha256(manifest_path),
            "files": manifest["files"]
        }

        marker_path.write_text(
            json.dumps(
                marker_payload,
                indent=2,
                sort_keys=True
            ),
            encoding="utf-8"
        )

        if args.output_dir:
            target = Path(args.output_dir) / prefix
            target.mkdir(parents=True, exist_ok=True)

            import shutil

            for filename, path, _ in generated:
                shutil.copyfile(path, target / filename)

            shutil.copyfile(
                manifest_path,
                target / "manifest.json"
            )

            # Written last.
            shutil.copyfile(
                marker_path,
                target / "_SUCCESS"
            )

        if args.target_bucket:
            from google.cloud import storage

            client = storage.Client()
            bucket = client.bucket(args.target_bucket)

            for filename, path, digest in generated:
                result = upload_file(
                    bucket,
                    path,
                    f"{prefix}/{filename}",
                    digest
                )

                print(f"{filename}: {result}")

            upload_file(
                bucket,
                manifest_path,
                f"{prefix}/manifest.json",
                sha256(manifest_path)
            )

            # Consumers must wait for this object.
            upload_file(
                bucket,
                marker_path,
                f"{prefix}/_SUCCESS",
                sha256(marker_path)
            )

        print(json.dumps(manifest, indent=2))
        print("Bundle completed:", prefix)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--run-date", required=True)

    parser.add_argument(
        "--scenario",
        choices=["bootstrap", "daily"],
        default="daily"
    )

    parser.add_argument("--source-dir")
    parser.add_argument("--source-bucket")

    parser.add_argument("--output-dir")
    parser.add_argument("--target-bucket")

    parser.add_argument(
        "--late-days",
        type=int,
        default=7
    )

    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--schema-drift",
        choices=["none", "additive", "breaking"],
        default="none"
    )

    parser.add_argument(
        "--inject-malformed",
        action="store_true"
    )

    args = parser.parse_args()

    if bool(args.source_dir) == bool(args.source_bucket):
        parser.error(
            "Specify exactly one of --source-dir or --source-bucket"
        )

    if not args.output_dir and not args.target_bucket:
        parser.error(
            "Specify --output-dir or --target-bucket"
        )

    if not 1 <= args.late_days <= 30:
        parser.error("--late-days must be between 1 and 30")

    if (
        args.scenario == "bootstrap"
        and (
            args.schema_drift != "none"
            or args.inject_malformed
        )
    ):
        parser.error(
            "Keep bootstrap clean; inject faults in daily runs"
        )

    build_bundle(args)


if __name__ == "__main__":
    main()
