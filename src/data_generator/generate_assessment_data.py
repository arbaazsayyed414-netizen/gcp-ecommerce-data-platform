import argparse
import csv
import random
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path


FIRST_NAMES = [
    "Rahul", "Aisha", "Amit", "Priya", "Rohan",
    "Sneha", "Vikram", "Sara", "Arjun", "Neha",
    "David", "John", "Emily", "James", "Maria"
]

LAST_NAMES = [
    "Sharma", "Khan", "Patel", "Singh", "Gupta",
    "Verma", "Mehta", "Reddy", "Jain", "Das",
    "Smith", "Brown", "Wilson"
]

CITIES = [
    "Mumbai", "Pune", "Delhi", "Bengaluru",
    "Hyderabad", "Chennai", "Kolkata",
    "London", "New York", "Singapore", "Dubai"
]

CATEGORIES = {
    "Electronics": [
        ("Laptop", 600),
        ("Headphones", 30),
        ("Mobile", 300)
    ],
    "Fashion": [
        ("T-Shirt", 15),
        ("Jeans", 35),
        ("Shoes", 50)
    ],
    "Home": [
        ("Chair", 45),
        ("Table", 120),
        ("Lamp", 20)
    ],
    "Books": [
        ("Python Book", 15),
        ("SQL Book", 18),
        ("Cloud Computing Book", 25)
    ]
}

STATUSES = [
    "PLACED",
    "SHIPPED",
    "DELIVERED",
    "CANCELLED"
]

CURRENCIES = ["USD", "EUR", "GBP", "INR"]

PAYMENT_METHODS = [
    "CARD",
    "UPI",
    "NET_BANKING",
    "WALLET"
]


def utc_timestamp(value):
    return value.astimezone(timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


def write_csv(path, columns, rows):
    path.parent.mkdir(parents=True, exist_ok=True)

    count = 0

    with path.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow(columns)

        for row in rows:
            writer.writerow(row)
            count += 1

            if count % 100000 == 0:
                print(f"{path.name}: {count:,} rows")

    return count


def generate_customers(count, rng, start_date):
    for i in range(1, count + 1):
        registration_date = (
            start_date - timedelta(days=rng.randint(1, 730))
        )

        yield [
            f"CUST{i:06d}",
            (
                f"{rng.choice(FIRST_NAMES)} "
                f"{rng.choice(LAST_NAMES)}"
            ),
            f"customer{i:06d}@example.com",
            f"+91{i:010d}",
            f"{rng.randint(1, 999)} Example Street",
            rng.choice(CITIES),
            registration_date.isoformat(),
            1,
            utc_timestamp(
                datetime.combine(
                    registration_date,
                    datetime.min.time(),
                    tzinfo=timezone.utc
                )
            )
        ]


def generate_products(count, rng, start_date):
    categories = list(CATEGORIES.keys())

    for i in range(1, count + 1):
        category = rng.choice(categories)
        product_name, base_price = rng.choice(
            CATEGORIES[category]
        )

        price = round(
            base_price * rng.uniform(0.8, 1.2),
            2
        )

        yield [
            f"PROD{i:05d}",
            f"{product_name} Model {i:05d}",
            category,
            f"SKU{i:05d}",
            price,
            "USD",
            rng.randint(0, 1000),
            1,
            utc_timestamp(
                datetime.combine(
                    start_date,
                    datetime.min.time(),
                    tzinfo=timezone.utc
                )
            )
        ]


def generate_orders(
    count,
    customer_count,
    product_count,
    start_date,
    days,
    rng,
    stats
):
    # Roughly 5% of orders originate from marketplace.
    # Most other orders originate from the first-party website.
    channels = ["WEB", "APP", "MARKETPLACE"]

    # Synthetic FX multipliers used only to create varied
    # local-currency order amounts. Official daily FX rates
    # will be generated separately in the file-generator phase.
    currency_multipliers = {
        "USD": 1.0,
        "EUR": 0.92,
        "GBP": 0.79,
        "INR": 83.0
    }

    for i in range(1, count + 1):
        order_date = start_date + timedelta(
            days=rng.randrange(days)
        )

        order_time = datetime.combine(
            order_date,
            datetime.min.time(),
            tzinfo=timezone.utc
        ) + timedelta(
            seconds=rng.randrange(86400)
        )

        channel = rng.choices(
            channels,
            weights=[70, 25, 5],
            k=1
        )[0]

        status = rng.choices(
            STATUSES,
            weights=[15, 20, 60, 5],
            k=1
        )[0]

        currency = rng.choice(CURRENCIES)
        quantity = rng.randint(1, 5)

        # Use integer minor units for exact monetary
        # calculations before writing decimal values.
        unit_price_minor = rng.randint(1000, 100000)

        multiplier = currency_multipliers[currency]

        local_unit_minor = round(
            unit_price_minor * multiplier
        )

        total_minor = local_unit_minor * quantity

        updated_at = order_time + timedelta(
            minutes=rng.randint(0, 120)
        )

        stats["channels"][channel] += 1
        stats["statuses"][status] += 1
        stats["currencies"][currency] += 1

        yield [
            f"ORD{i:08d}",
            f"CUST{rng.randint(1, customer_count):06d}",
            f"PROD{rng.randint(1, product_count):05d}",
            quantity,
            f"{local_unit_minor / 100:.2f}",
            f"{total_minor / 100:.2f}",
            currency,
            status,
            channel,
            rng.choice(PAYMENT_METHODS),
            utc_timestamp(order_time),
            utc_timestamp(updated_at),
            1
        ]


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Generate reproducible synthetic e-commerce "
            "assessment datasets."
        )
    )

    parser.add_argument(
        "--orders",
        type=int,
        default=1000000
    )

    parser.add_argument(
        "--customers",
        type=int,
        default=200000
    )

    parser.add_argument(
        "--products",
        type=int,
        default=5000
    )

    parser.add_argument(
        "--days",
        type=int,
        default=60
    )

    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=date.today(),
        help="Inclusive final order date, YYYY-MM-DD"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/sample/assessment")
    )

    args = parser.parse_args()

    for name in ("orders", "customers", "products", "days"):
        if getattr(args, name) <= 0:
            parser.error(f"--{name} must be greater than zero")

    return args


def main():
    args = parse_args()

    start_date = (
        args.end_date - timedelta(days=args.days - 1)
    )

    output_dir = args.output_dir

    # Independent deterministic streams ensure that changing
    # customer volume does not silently alter product attributes.
    customer_rng = random.Random(args.seed + 1)
    product_rng = random.Random(args.seed + 2)
    order_rng = random.Random(args.seed + 3)

    stats = {
        "channels": Counter(),
        "statuses": Counter(),
        "currencies": Counter()
    }

    print("=== E-COMMERCE ASSESSMENT DATA GENERATOR ===")
    print(f"Output directory : {output_dir}")
    print(f"Historical start : {start_date}")
    print(f"Historical end   : {args.end_date}")
    print(f"Historical days  : {args.days}")
    print(f"Random seed      : {args.seed}")

    customer_total = write_csv(
        output_dir / "customers.csv",
        [
            "customer_id",
            "customer_name",
            "email",
            "phone",
            "address",
            "city",
            "registration_date",
            "version",
            "updated_at"
        ],
        generate_customers(
            args.customers,
            customer_rng,
            start_date
        )
    )

    product_total = write_csv(
        output_dir / "products.csv",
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
        generate_products(
            args.products,
            product_rng,
            start_date
        )
    )

    order_total = write_csv(
        output_dir / "orders.csv",
        [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
            "currency",
            "status",
            "channel",
            "payment_method",
            "created_at",
            "updated_at",
            "version"
        ],
        generate_orders(
            args.orders,
            args.customers,
            args.products,
            start_date,
            args.days,
            order_rng,
            stats
        )
    )

    print("\n=== GENERATION SUMMARY ===")
    print(f"Customers : {customer_total:,}")
    print(f"Products  : {product_total:,}")
    print(f"Orders    : {order_total:,}")

    print("\nOrder channel distribution:")
    for key, value in stats["channels"].items():
        print(
            f"  {key:15} {value:>10,} "
            f"({100 * value / order_total:.2f}%)"
        )

    print("\nOrder status distribution:")
    for key, value in stats["statuses"].items():
        print(
            f"  {key:15} {value:>10,} "
            f"({100 * value / order_total:.2f}%)"
        )

    print("\nCurrency distribution:")
    for key, value in stats["currencies"].items():
        print(
            f"  {key:15} {value:>10,} "
            f"({100 * value / order_total:.2f}%)"
        )

    print("\nGeneration completed successfully.")


if __name__ == "__main__":
    main()
