
CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_vault`
(
    customer_token STRING NOT NULL,
    customer_name STRING,
    email STRING,
    phone STRING,
    address STRING,
    city STRING,
    source_version INT64,
    vault_updated_at TIMESTAMP NOT NULL
)
CLUSTER BY customer_token;

CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_restricted.pii_lookup_audit`
(
    request_id STRING NOT NULL,
    request_timestamp TIMESTAMP NOT NULL,
    caller_identity STRING NOT NULL,
    customer_token STRING NOT NULL,
    purpose STRING,
    outcome STRING NOT NULL
)
PARTITION BY DATE(request_timestamp)
CLUSTER BY caller_identity;

