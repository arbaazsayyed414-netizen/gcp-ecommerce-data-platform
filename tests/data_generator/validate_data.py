import argparse
import csv
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path


def validate(path):
    customers = set()
    products = set()

    with (path / "customers.csv").open() as f:
        for row in csv.DictReader(f):
            customer_id = row["customer_id"]
            assert customer_id not in customers
            customers.add(customer_id)

    with (path / "products.csv").open() as f:
        for row in csv.DictReader(f):
            product_id = row["product_id"]
            assert product_id not in products
            products.add(product_id)

    orders = set()
    dates = Counter()
    channels = Counter()
    total_amount = Decimal("0")

    with (path / "orders.csv").open() as f:
        for row in csv.DictReader(f):
            order_id = row["order_id"]

            assert order_id not in orders
            orders.add(order_id)

            assert row["customer_id"] in customers
            assert row["product_id"] in products

            quantity = int(row["quantity"])
            unit_price = Decimal(row["unit_price"])
            amount = Decimal(row["total_amount"])

            assert quantity > 0
            assert unit_price * quantity == amount
            assert row["currency"] in {
                "USD", "EUR", "GBP", "INR"
            }

            created = datetime.fromisoformat(
                row["created_at"].replace("Z", "+00:00")
            )

            updated = datetime.fromisoformat(
                row["updated_at"].replace("Z", "+00:00")
            )

            assert updated >= created

            dates[created.date()] += 1
            channels[row["channel"]] += 1
            total_amount += amount

    assert len(orders) > 0

    print("=== DATA VALIDATION PASSED ===")
    print(f"Unique customers : {len(customers):,}")
    print(f"Unique products  : {len(products):,}")
    print(f"Unique orders    : {len(orders):,}")
    print(f"Distinct dates   : {len(dates)}")
    print(f"Minimum date     : {min(dates)}")
    print(f"Maximum date     : {max(dates)}")
    print(f"Marketplace %    : "
          f"{100 * channels['MARKETPLACE'] / len(orders):.2f}%")
    print(f"Sum local amounts (mixed currencies; diagnostic only): "
          f"{total_amount:,.2f}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args()
    validate(args.data_dir)
