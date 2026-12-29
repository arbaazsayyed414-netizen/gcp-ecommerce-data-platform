CREATE TABLE IF NOT EXISTS
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
(
    product_id STRING NOT NULL,
    product_name STRING,
    category STRING,
    unit_price NUMERIC,
    source_payload STRING,
    record_hash STRING NOT NULL,
    effective_from TIMESTAMP NOT NULL,
    effective_to TIMESTAMP,
    is_current BOOL NOT NULL,
    created_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(effective_from)
CLUSTER BY product_id;
