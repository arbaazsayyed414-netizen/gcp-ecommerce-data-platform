CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
(
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    product_id STRING,
    quantity INT64,
    unit_price NUMERIC,
    total_amount NUMERIC,
    currency STRING,
    order_status STRING,
    order_timestamp TIMESTAMP NOT NULL,
    order_date DATE NOT NULL,
    source_updated_at TIMESTAMP,
    source_version INT64 NOT NULL,
    source STRING,
    source_payload STRING,
    record_hash STRING NOT NULL,
    batch_id STRING,
    processed_at TIMESTAMP,
    first_seen_at TIMESTAMP,
    last_updated_at TIMESTAMP
)
PARTITION BY order_date
CLUSTER BY order_id, customer_id, product_id;
