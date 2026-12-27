CREATE TABLE IF NOT EXISTS
  `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items`
(
    order_id STRING NOT NULL,
    item_id STRING NOT NULL,
    product_id STRING NOT NULL,
    quantity INT64 NOT NULL,
    unit_price NUMERIC NOT NULL,
    currency STRING NOT NULL,
    amount_local NUMERIC NOT NULL,
    fx_rate NUMERIC NOT NULL,
    amount_usd NUMERIC NOT NULL,
    source_version INT64 NOT NULL,
    source_updated_at TIMESTAMP NOT NULL,
    first_seen_date DATE NOT NULL,
    last_logical_date DATE NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
PARTITION BY first_seen_date
CLUSTER BY order_id, item_id, product_id
OPTIONS (
    description = 'Current version of e-commerce order line items'
);
