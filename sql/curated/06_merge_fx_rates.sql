
-- Only process the requested Airflow batch.

CREATE TEMP TABLE incoming_fx AS
SELECT
    rate_date,
    currency,
    rate_to_usd,
    source
FROM
    `ecommerce-de-assessment.ecommerce_dev_staging.fx_rates`
WHERE batch_id = @batch_id;


-- Prevent ambiguous or invalid source records.

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT TO_JSON_STRING(STRUCT(rate_date, currency)))
    FROM incoming_fx
) AS 'Duplicate FX business keys detected';

ASSERT (
    SELECT COUNTIF(
        rate_date IS NULL
        OR currency IS NULL
        OR NOT REGEXP_CONTAINS(currency, r'^[A-Z]{3}$')
        OR rate_to_usd IS NULL
        OR rate_to_usd <= 0
        OR (currency = 'USD' AND rate_to_usd != 1)
    ) = 0
    FROM incoming_fx
) AS 'Invalid FX records detected';


-- Insert new rates and update corrected rates.

MERGE
    `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates` AS T
USING incoming_fx AS S

ON T.rate_date = S.rate_date
AND T.currency = S.currency

WHEN MATCHED AND (
    T.rate_to_usd IS DISTINCT FROM S.rate_to_usd
    OR T.source IS DISTINCT FROM S.source
)
THEN UPDATE SET
    rate_to_usd = S.rate_to_usd,
    source = S.source,
    updated_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
INSERT (
    rate_date,
    currency,
    rate_to_usd,
    source,
    created_at,
    updated_at
)
VALUES (
    S.rate_date,
    S.currency,
    S.rate_to_usd,
    S.source,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
);
