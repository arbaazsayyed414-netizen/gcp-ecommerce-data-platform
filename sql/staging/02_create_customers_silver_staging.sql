CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load`
(
    customer_id STRING,
    customer_name STRING,
    email STRING,
    phone STRING,
    address STRING,
    city STRING,
    registration_date DATE,
    source_version INT64,
    source_updated_at TIMESTAMP,
    logical_date DATE NOT NULL,
    batch_id STRING NOT NULL,
    loaded_at TIMESTAMP NOT NULL
)
PARTITION BY logical_date
CLUSTER BY batch_id, customer_id;
