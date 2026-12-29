SELECT 'daily_sales' AS mart, COUNT(*) AS row_count
FROM `ecommerce-de-assessment.ecommerce_dev_marts.daily_sales`
UNION ALL
SELECT 'product_performance', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.product_performance`
UNION ALL
SELECT 'customer_performance', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.customer_performance`
UNION ALL
SELECT 'order_status_summary', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.order_status_summary`
UNION ALL
SELECT 'hourly_sales', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.hourly_sales`
UNION ALL
SELECT 'daily_item_sales', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.daily_item_sales`
UNION ALL
SELECT 'customer_lifetime_value', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.customer_lifetime_value`
UNION ALL
SELECT 'daily_operational_summary', COUNT(*)
FROM `ecommerce-de-assessment.ecommerce_dev_marts.daily_operational_summary`
ORDER BY mart;

ASSERT (
    SELECT COALESCE(SUM(total_orders), 0) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
    )
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.daily_sales`
) AS 'Daily sales reconciliation failed';

ASSERT (
    SELECT COALESCE(SUM(total_orders), 0) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
    )
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.product_performance`
) AS 'Product reconciliation failed';

ASSERT (
    SELECT COALESCE(SUM(total_orders), 0) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
    )
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.customer_performance`
) AS 'Customer reconciliation failed';

ASSERT (
    SELECT COALESCE(SUM(total_orders), 0) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
    )
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.order_status_summary`
) AS 'Status reconciliation failed';

ASSERT (
    SELECT COALESCE(SUM(total_orders), 0) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
    )
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.hourly_sales`
) AS 'Hourly reconciliation failed';

ASSERT (
    SELECT COUNT(*) = 0
    FROM `ecommerce-de-assessment.ecommerce_dev_marts.daily_operational_summary`
    WHERE total_orders != unique_orders
) AS 'Duplicate orders detected';

SELECT 'ALL MART QUALITY TESTS PASSED' AS status;
