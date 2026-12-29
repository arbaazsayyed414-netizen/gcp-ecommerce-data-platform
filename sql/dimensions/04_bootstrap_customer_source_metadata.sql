-- ======================================================
-- CUSTOMER DIMENSION SOURCE METADATA BOOTSTRAP
-- Purpose:
--   Prepare the verified legacy baseline for source-aware
--   SCD Type 2 processing without creating false history.
-- ======================================================

-- STEP 1: Extend the existing dimension schema.
-- Nullable columns preserve compatibility with existing data.

ALTER TABLE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
ADD COLUMN IF NOT EXISTS source_version INT64;

ALTER TABLE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
ADD COLUMN IF NOT EXISTS source_updated_at TIMESTAMP;

-- STEP 2: Verify that the incoming baseline is unique.

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_id)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load`
    WHERE batch_id = @batch_id
) AS 'Incoming customer baseline contains duplicate customer IDs';

-- STEP 3: Verify current dimension uniqueness.

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_id)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
) AS 'Current customer dimension contains duplicate customer IDs';

-- STEP 4: Verify all business attributes still match.
-- Phone comparison uses canonical digits for this dataset.

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load` s
    LEFT JOIN
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
    ON s.customer_id = t.customer_id
    AND t.is_current = TRUE
    WHERE s.batch_id = @batch_id
    AND (
        t.customer_id IS NULL
        OR s.customer_name IS DISTINCT FROM t.customer_name
        OR s.email IS DISTINCT FROM t.email
        OR REGEXP_REPLACE(s.phone, r'[^0-9]', '')
           IS DISTINCT FROM
           REGEXP_REPLACE(t.phone, r'[^0-9]', '')
        OR s.address IS DISTINCT FROM t.address
        OR s.city IS DISTINCT FROM t.city
        OR s.registration_date
           IS DISTINCT FROM t.registration_date
    )
) AS 'Customer baseline reconciliation failed; bootstrap aborted';

-- STEP 5: Backfill only missing source metadata.

BEGIN TRANSACTION;

UPDATE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
SET
    source_version = s.source_version,
    source_updated_at = s.source_updated_at
FROM
    `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load` s
WHERE s.batch_id = @batch_id
AND t.customer_id = s.customer_id
AND t.is_current = TRUE
AND t.source_version IS NULL
AND t.source_updated_at IS NULL;

-- STEP 6: Ensure every baseline record has correct metadata.

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load` s
    JOIN
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
    ON s.customer_id = t.customer_id
    AND t.is_current = TRUE
    WHERE s.batch_id = @batch_id
    AND (
        t.source_version IS DISTINCT FROM s.source_version
        OR t.source_updated_at IS DISTINCT FROM s.source_updated_at
    )
) AS 'Customer source metadata backfill incomplete or conflicting';

COMMIT TRANSACTION;

-- STEP 7: Final verification.

SELECT
    COUNT(*) AS total_dimension_records,
    COUNT(DISTINCT customer_id) AS distinct_customers,
    COUNTIF(is_current) AS current_customers,
    COUNTIF(NOT is_current) AS historical_records,
    COUNTIF(source_version IS NOT NULL)
        AS customers_with_source_version,
    COUNTIF(source_updated_at IS NOT NULL)
        AS customers_with_source_timestamp,
    MIN(source_version) AS minimum_source_version,
    MAX(source_version) AS maximum_source_version
FROM
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`;
