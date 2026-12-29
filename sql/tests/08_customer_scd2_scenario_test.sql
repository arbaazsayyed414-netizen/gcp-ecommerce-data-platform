-- ======================================================
-- CUSTOMER DIMENSION - SOURCE AWARE SCD TYPE 2
-- ======================================================
-- Supports:
--   1. New customer insertion
--   2. Historical version preservation
--   3. Exact replay idempotency
--   4. Stale source version protection
--   5. Phone format normalization
--   6. Transactional rollback testing
-- ======================================================

-- STEP 1: Prepare incoming customer snapshot.


-- CONTROLLED SCD2 TEST FIXTURE
-- Four real baseline customers plus one synthetic customer.

CREATE TEMP TABLE incoming_customers AS

WITH baseline AS (
    SELECT
        s.customer_id,
        s.customer_name,
        s.email,
        REGEXP_REPLACE(s.phone, r'[^0-9]', '') AS phone,
        s.address,
        s.city,
        s.registration_date,
        s.source_version,
        s.source_updated_at,
        t.effective_from,

        ROW_NUMBER() OVER (
            ORDER BY s.customer_id
        ) AS scenario_number

    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load` s

    JOIN
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t

    ON s.customer_id = t.customer_id
    AND t.is_current = TRUE

    WHERE s.batch_id = @batch_id

    QUALIFY scenario_number <= 4
)

SELECT
    customer_id,
    customer_name AS name,
    email,
    phone,
    address,

    CASE
        WHEN scenario_number = 1
            THEN CONCAT(COALESCE(city, ''), '_SCD2_TEST')
        ELSE city
    END AS city,

    registration_date,

    CASE
        WHEN scenario_number IN (1, 2)
            THEN source_version + 1
        WHEN scenario_number = 3
            THEN source_version - 1
        ELSE source_version
    END AS source_version,

    CASE
        WHEN scenario_number IN (1, 2)
            THEN TIMESTAMP_ADD(
                effective_from,
                INTERVAL 1 SECOND
            )
        ELSE source_updated_at
    END AS source_updated_at

FROM baseline

UNION ALL

SELECT
    'TEST_SCD2_NEW_CUSTOMER',
    'SCD2 Test Customer',
    'scd2-test@example.invalid',
    '9999999999',
    'Synthetic test address',
    'Mumbai',
    DATE '2026-12-27',
    1,

    (
        SELECT TIMESTAMP_ADD(
            MAX(effective_from),
            INTERVAL 1 SECOND
        )
        FROM baseline
    );


-- STEP 2: Validate incoming records.

ASSERT (
    SELECT COUNT(*) > 0
    FROM incoming_customers
) AS 'Incoming customer batch is empty';

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_id)
    FROM incoming_customers
) AS 'Duplicate customer IDs detected';

ASSERT (
    SELECT COUNT(*) = 0
    FROM incoming_customers
    WHERE customer_id IS NULL
       OR source_version IS NULL
       OR source_updated_at IS NULL
) AS 'Missing mandatory customer metadata';

-- STEP 3: Start atomic transaction.

BEGIN TRANSACTION;

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
    AND (
        source_version IS NULL
        OR source_updated_at IS NULL
    )
) AS 'Current dimension contains uninitialized source metadata';

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_id)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
) AS 'Duplicate current customer versions detected';

-- STEP 4: Compare incoming records with current dimension.

CREATE TEMP TABLE customer_changes AS
WITH comparison AS (
    SELECT
        s.*,
        t.customer_id AS existing_customer_id,
        t.source_version AS existing_version,
        t.source_updated_at AS existing_updated_at,
        t.effective_from AS existing_effective_from,

        (
            s.name IS DISTINCT FROM t.customer_name
            OR s.email IS DISTINCT FROM t.email
            OR s.phone IS DISTINCT FROM
                REGEXP_REPLACE(t.phone, r'[^0-9]', '')
            OR s.address IS DISTINCT FROM t.address
            OR s.city IS DISTINCT FROM t.city
            OR s.registration_date
                IS DISTINCT FROM t.registration_date
        ) AS attributes_changed

    FROM incoming_customers s

    LEFT JOIN
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
    ON s.customer_id = t.customer_id
    AND t.is_current = TRUE
)

SELECT
    *,

    CASE
        -- Brand new customer.
        WHEN existing_customer_id IS NULL
            THEN 'INSERT'

        -- Older source version must never overwrite newer data.
        WHEN source_version < existing_version
            THEN 'STALE'

        -- Same version but older source timestamp.
        WHEN source_version = existing_version
             AND source_updated_at < existing_updated_at
            THEN 'STALE'

        -- Exact source metadata replay.
        WHEN source_version = existing_version
             AND source_updated_at = existing_updated_at
             AND NOT attributes_changed
            THEN 'REPLAY'

        -- Identical source metadata but conflicting business data.
        WHEN source_version = existing_version
             AND source_updated_at = existing_updated_at
             AND attributes_changed
            THEN 'CONFLICT'

        -- Newer metadata but no genuine business change.
        WHEN NOT attributes_changed
            THEN 'METADATA_ONLY'

        -- Prevent invalid historical date ranges.
        WHEN source_updated_at <= existing_effective_from
            THEN 'INVALID_EFFECTIVE_TIME'

        -- Genuine business attribute change.
        ELSE 'CHANGE'
    END AS action

FROM comparison;


-- Verify the five expected classifications.

ASSERT (
    SELECT
        COUNT(*) = 5
        AND COUNTIF(action = 'CHANGE') = 1
        AND COUNTIF(action = 'INSERT') = 1
        AND COUNTIF(action = 'METADATA_ONLY') = 1
        AND COUNTIF(action = 'STALE') = 1
        AND COUNTIF(action = 'REPLAY') = 1
    FROM customer_changes
) AS 'Controlled SCD2 scenario classification failed';

-- STEP 5: Stop unsafe changes before modifying data.

ASSERT (
    SELECT COUNT(*) = 0
    FROM customer_changes
    WHERE action = 'CONFLICT'
) AS 'Conflicting customer records with identical source metadata';

ASSERT (
    SELECT COUNT(*) = 0
    FROM customer_changes
    WHERE action = 'INVALID_EFFECTIVE_TIME'
) AS 'Incoming change would create invalid SCD2 date range';

-- STEP 6: Expire genuinely changed current records.

UPDATE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
SET
    is_current = FALSE,
    effective_to = c.source_updated_at
FROM customer_changes c
WHERE c.action = 'CHANGE'
AND t.customer_id = c.customer_id
AND t.is_current = TRUE;

-- STEP 7: Update metadata for unchanged newer records.
-- No historical record is created.

UPDATE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
SET
    source_version = c.source_version,
    source_updated_at = c.source_updated_at
FROM customer_changes c
WHERE c.action = 'METADATA_ONLY'
AND t.customer_id = c.customer_id
AND t.is_current = TRUE;

-- STEP 8: Insert new customers and new SCD2 versions.

INSERT INTO
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
(
    customer_id,
    customer_name,
    email,
    phone,
    address,
    city,
    registration_date,
    record_hash,
    effective_from,
    effective_to,
    is_current,
    created_at,
    source_version,
    source_updated_at
)

SELECT
    customer_id,
    name,
    email,
    phone,
    address,
    city,
    registration_date,

    TO_HEX(
        SHA256(
            TO_JSON_STRING(
                STRUCT(
                    name AS customer_name,
                    email AS email,
                    phone AS phone,
                    address AS address,
                    city AS city,
                    registration_date AS registration_date
                )
            )
        )
    ) AS record_hash,

    source_updated_at AS effective_from,
    CAST(NULL AS TIMESTAMP) AS effective_to,
    TRUE AS is_current,
    CURRENT_TIMESTAMP() AS created_at,
    source_version,
    source_updated_at

FROM customer_changes

WHERE action IN ('INSERT', 'CHANGE');

-- STEP 9: Post-DML validation.

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_id)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
) AS 'SCD2 created duplicate current customer records';

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE effective_to IS NOT NULL
    AND effective_to <= effective_from
) AS 'Invalid SCD2 effective date range detected';

ASSERT (
    SELECT COUNT(*) = 0
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE (
        is_current = TRUE
        AND effective_to IS NOT NULL
    )
    OR (
        is_current = FALSE
        AND effective_to IS NULL
    )
) AS 'Invalid current/historical record flags';

-- STEP 10: Publish action-level processing statistics.

SELECT
    action,
    COUNT(*) AS customer_count
FROM customer_changes
GROUP BY action
ORDER BY action;

-- STEP 11: Controlled transaction commit or rollback.

IF @apply_changes THEN

    COMMIT TRANSACTION;

ELSE

    ROLLBACK TRANSACTION;

END IF;

SELECT
    @batch_id AS batch_id,
    @apply_changes AS changes_committed;

-- STEP 12: Final persisted dimension statistics.

SELECT
    COUNT(*) AS total_dimension_records,
    COUNT(DISTINCT customer_id) AS distinct_customers,
    COUNTIF(is_current) AS current_customers,
    COUNTIF(NOT is_current) AS historical_records,
    COUNTIF(source_version IS NOT NULL)
        AS records_with_source_version,
    COUNTIF(source_updated_at IS NOT NULL)
        AS records_with_source_timestamp
FROM
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`;
