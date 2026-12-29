WITH source AS (
    SELECT *
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load`
    WHERE batch_id = @batch_id
),

current_dimension AS (
    SELECT *
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
),

comparison AS (
    SELECT
        s.customer_id,

        t.customer_id IS NOT NULL AS customer_exists,

        (
            s.customer_name IS NOT DISTINCT FROM t.customer_name
            AND s.email IS NOT DISTINCT FROM t.email
            AND s.phone IS NOT DISTINCT FROM t.phone
            AND s.address IS NOT DISTINCT FROM t.address
            AND s.city IS NOT DISTINCT FROM t.city
            AND s.registration_date
                IS NOT DISTINCT FROM t.registration_date
        ) AS attributes_match,

        s.source_version,
        s.source_updated_at,
        t.effective_from,
        t.record_hash

    FROM source s
    LEFT JOIN current_dimension t
        ON s.customer_id = t.customer_id
)

SELECT
    COUNT(*) AS incoming_customers,

    COUNTIF(customer_exists) AS existing_customers,

    COUNTIF(NOT customer_exists) AS new_customers,

    COUNTIF(
        customer_exists
        AND attributes_match
    ) AS matching_business_attributes,

    COUNTIF(
        customer_exists
        AND NOT attributes_match
    ) AS changed_business_attributes,

    COUNTIF(source_version = 1) AS version_1_customers,

    COUNTIF(
        customer_exists
        AND source_updated_at < effective_from
    ) AS source_timestamp_before_current_effective_date

FROM comparison;
