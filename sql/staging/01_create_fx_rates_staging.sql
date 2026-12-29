CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_staging.fx_rates`
(
    rate_date DATE NOT NULL,
    currency STRING NOT NULL,
    rate_to_usd NUMERIC NOT NULL,
    source STRING,
    batch_id STRING NOT NULL,
    loaded_at TIMESTAMP NOT NULL
)
PARTITION BY rate_date
CLUSTER BY currency, batch_id;
