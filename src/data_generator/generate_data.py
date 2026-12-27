import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


FIRST_NAMES = [
    "Rahul", "Aisha", "Amit", "Priya", "Rohan",
    "Sneha", "Vikram", "Sara", "Arjun", "Neha"
]

LAST_NAMES = [
    "Sharma", "Khan", "Patel", "Singh", "Gupta",
    "Verma", "Mehta", "Reddy", "Jain", "Das"
]

CITIES = [
    "Mumbai", "Pune", "Delhi", "Bengaluru",
    "Hyderabad", "Chennai", "Kolkata"
]

CATEGORIES = {
    "Electronics": [
        ("Laptop", 60000),
        ("Headphones", 2000),
        ("Mobile", 25000)
    ],
    "Fashion": [
        ("T-Shirt", 500),
        ("Jeans", 1500),
        ("Shoes", 3000)
    ],
    "Home": [
        ("Chair", 2500),
        ("Table", 5000),
        ("Lamp", 800)
    ],
    "Books": [
        ("Python Book", 600),
        ("SQL Book", 700),
        ("Cloud Computing Book", 900)
    ]
}

STATUSES = [
    "PLACED",
    "SHIPPED",
    "DELIVERED",
    "CANCELLED"
]

END_DATE = datetime(
    2026, 12, 26, 23, 59, 59,
    tzinfo=timezone.utc
)


def write_csv(path, columns, rows):
    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(columns)
        writer.writerows(rows)


def generate_customers(count, rng):
    for i in range(1, count + 1):
        customer_id = f"CUST{i:06d}"

        name = (
            f"{rng.choice(FIRST_NAMES)} "
            f"{rng.choice(LAST_NAMES)}"
        )

        registration_date = (
            END_DATE - timedelta(days=rng.randint(60, 730))
        ).date()

        yield [
            customer_id,
            name,
            f"customer{i:06d}@example.com",
            f"+919{ i:09d}",
            f"{rng.randint(1, 999)} Example Street",
            rng.choice(CITIES),
            registration_date.isoformat()
        ]


def generate_products(count, rng):
    categories = list(CATEGORIES.keys())

    for i in range(1, count + 1):
        product_rng = random.Random(i)
        category = product_rng.choice(categories)
        product_name, price = rng.choice(
            CATEGORIES[category]
        )

        yield [
            f"PROD{i:05d}",
            f"{product_name} {i}",
            category,
            price,
            "ACTIVE"
        ]


def generate_orders(
    count,
    customer_count,
    product_count,
    days,
    rng
):
    for i in range(1, count + 1):
        customer_number = rng.randint(1, customer_count)
        product_number = rng.randint(1, product_count)

        # Reproduce the price assigned to this product.
        product_rng = random.Random(product_number)

        category = product_rng.choice(
            list(CATEGORIES.keys())
        )

        _, unit_price = product_rng.choice(
            CATEGORIES[category]
        )

        quantity = rng.randint(1, 5)

        order_timestamp = END_DATE - timedelta(
            seconds=rng.randint(0, days * 86400 - 1)
        )

        yield [
            f"ORD{i:08d}",
            f"CUST{customer_number:06d}",
            f"PROD{product_number:05d}",
            quantity,
            unit_price,
            quantity * unit_price,
            order_timestamp.isoformat(),
            rng.choices(
                STATUSES,
                weights=[10, 15, 70, 5],
                k=1
            )[0]
        ]


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--customers", type=int, default=1000
    )

    parser.add_argument(
        "--products", type=int, default=100
    )

    parser.add_argument(
        "--orders", type=int, default=5000
    )

    parser.add_argument(
        "--days", type=int, default=5
    )

    parser.add_argument(
        "--output", default="data/sample"
    )

    args = parser.parse_args()

    if min(
        args.customers,
        args.products,
        args.orders,
        args.days
    ) < 1:
        parser.error("All counts and days must be positive")

    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)

    print("Generating customers...")

    write_csv(
        output / "customers.csv",
        [
            "customer_id",
            "customer_name",
            "email",
            "phone",
            "address",
            "city",
            "registration_date"
        ],
        generate_customers(
            args.customers,
            random.Random(42)
        )
    )

    print("Generating products...")

    write_csv(
        output / "products.csv",
        [
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "status"
        ],
        generate_products(
            args.products,
            random.Random(43)
        )
    )

    print("Generating orders...")

    write_csv(
        output / "orders.csv",
        [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "order_amount",
            "order_timestamp",
            "status"
        ],
        generate_orders(
            args.orders,
            args.customers,
            args.products,
            args.days,
            random.Random(44)
        )
    )

    print("Data generation completed successfully.")

    print(f"Customers: {args.customers}")
    print(f"Products : {args.products}")
    print(f"Orders   : {args.orders}")
    print(f"Output   : {output.resolve()}")


if __name__ == "__main__":
    main()
