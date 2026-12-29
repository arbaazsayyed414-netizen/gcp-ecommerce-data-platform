CREATE TABLE IF NOT EXISTS
`ecommerce-de-assessment.ecommerce_dev_curated.fx_rates`
(
    rate_date DATE NOT NULL,
    currency STRING NOT NULL,
    rate_to_usd NUMERIC NOT NULL,
    source STRING,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
PARTITION BY rate_date
CLUSTER BY currency;
