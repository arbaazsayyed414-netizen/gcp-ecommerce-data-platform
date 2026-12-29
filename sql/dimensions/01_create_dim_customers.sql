CREATE TABLE IF NOT EXISTS
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
(
    customer_id STRING NOT NULL,
    customer_name STRING,
    email STRING,
    phone STRING,
    address STRING,
    city STRING,
    registration_date DATE,
    record_hash STRING NOT NULL,
    effective_from TIMESTAMP NOT NULL,
    effective_to TIMESTAMP,
    is_current BOOL NOT NULL,
    created_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(effective_from)
CLUSTER BY customer_id;
