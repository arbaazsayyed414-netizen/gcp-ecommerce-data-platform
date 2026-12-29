
-- Check uniqueness.

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT TO_JSON_STRING(STRUCT(rate_date, currency)))
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates`
) AS 'Duplicate curated FX keys';


-- Check rate validity.

ASSERT (
    SELECT COUNTIF(
        rate_date IS NULL
        OR currency IS NULL
        OR NOT REGEXP_CONTAINS(currency, r'^[A-Z]{3}$')
        OR rate_to_usd IS NULL
        OR rate_to_usd <= 0
        OR (currency = 'USD' AND rate_to_usd != 1)
    ) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates`
) AS 'Invalid curated FX records';


-- Reconcile this batch with curated rates.

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.fx_rates` S
    LEFT JOIN
        `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates` T
    ON S.rate_date = T.rate_date
    AND S.currency = T.currency
    WHERE S.batch_id = @batch_id
      AND (
          T.rate_date IS NULL
          OR S.rate_to_usd IS DISTINCT FROM T.rate_to_usd
          OR S.source IS DISTINCT FROM T.source
      )
) AS 'FX staging-to-curated reconciliation failed';


-- Publish readable quality metrics.

SELECT
    @batch_id AS batch_id,
    COUNT(*) AS staged_records,
    COUNT(DISTINCT TO_JSON_STRING(STRUCT(rate_date, currency)))
        AS distinct_business_keys,
    COUNTIF(currency = 'USD') AS usd_records,
    COUNTIF(rate_to_usd <= 0) AS invalid_rates,
    'SUCCESS' AS quality_status
FROM
    `ecommerce-de-assessment.ecommerce_dev_staging.fx_rates`
WHERE batch_id = @batch_id;
