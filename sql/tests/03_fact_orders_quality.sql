SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT order_id) AS unique_orders,
    COUNTIF(order_id IS NULL) AS null_order_id,
    COUNTIF(customer_id IS NULL) AS null_customer_id,
    COUNTIF(order_timestamp IS NULL) AS null_timestamp,
    COUNTIF(total_amount IS NULL) AS null_amount,
    COUNTIF(source_version IS NULL) AS null_version,
    COUNTIF(record_hash IS NULL) AS null_hash,
    MIN(order_date) AS min_order_date,
    MAX(order_date) AS max_order_date,
    COUNT(DISTINCT order_date) AS partitions_used
FROM
`ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`;

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT order_id)
    FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
) AS 'Duplicate order IDs detected';

ASSERT (
    SELECT COUNTIF(
        order_id IS NULL
        OR customer_id IS NULL
        OR order_timestamp IS NULL
        OR total_amount IS NULL
        OR source_version IS NULL
        OR record_hash IS NULL
    ) = 0
    FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
) AS 'Mandatory columns contain NULL';

SELECT 'FACT ORDERS QUALITY PASSED' AS status;
