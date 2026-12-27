CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.daily_sales`
PARTITION BY order_date AS
SELECT
    order_date,
    COUNT(*) AS total_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    SUM(quantity) AS total_quantity,
    SUM(total_amount) AS gross_sales,
    AVG(total_amount) AS avg_order_value,
    COUNTIF(currency IS NULL) AS missing_currency_orders
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY order_date;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.product_performance` AS
SELECT
    o.product_id,
    p.product_name,
    p.category,
    COUNT(*) AS total_orders,
    SUM(o.quantity) AS total_quantity,
    SUM(o.total_amount) AS gross_sales
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` o
LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` p
    ON o.product_id = p.product_id
    AND p.is_current = TRUE
GROUP BY 1,2,3;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.customer_performance` AS
SELECT
    customer_id,
    COUNT(*) AS total_orders,
    SUM(total_amount) AS gross_sales,
    AVG(total_amount) AS avg_order_value,
    MIN(order_date) AS first_order_date,
    MAX(order_date) AS last_order_date
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY customer_id;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.order_status_summary`
PARTITION BY order_date AS
SELECT
    order_date,
    order_status,
    COUNT(*) AS total_orders,
    SUM(total_amount) AS gross_sales
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY 1,2;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.hourly_sales`
PARTITION BY order_date AS
SELECT
    order_date,
    EXTRACT(HOUR FROM order_timestamp AT TIME ZONE 'UTC') AS order_hour_utc,
    COUNT(*) AS total_orders,
    SUM(total_amount) AS gross_sales
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY 1,2;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.daily_item_sales`
PARTITION BY order_date AS
SELECT
    o.order_date,
    COUNT(*) AS total_items,
    COUNT(DISTINCT i.order_id) AS orders_with_items
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items` i
JOIN `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` o
    ON i.order_id = o.order_id
GROUP BY 1;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.customer_lifetime_value` AS
SELECT
    customer_id,
    COUNT(*) AS lifetime_orders,
    SUM(total_amount) AS lifetime_gross_sales,
    SAFE_DIVIDE(SUM(total_amount), COUNT(*)) AS lifetime_avg_order_value,
    DATE_DIFF(MAX(order_date), MIN(order_date), DAY) AS customer_activity_days
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY customer_id;

CREATE OR REPLACE TABLE
`ecommerce-de-assessment.ecommerce_dev_marts.daily_operational_summary`
PARTITION BY order_date AS
SELECT
    order_date,
    COUNT(*) AS total_orders,
    COUNT(DISTINCT order_id) AS unique_orders,
    COUNTIF(customer_id IS NULL) AS invalid_customers,
    COUNTIF(total_amount IS NULL) AS invalid_amounts,
    COUNTIF(currency IS NULL) AS missing_currency_orders
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders`
GROUP BY order_date;
