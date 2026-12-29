
-- E-commerce assessment: eight required business views
-- Assumptions: UTC dates, eight-hour item arrival grace period.
-- DELIVERED is treated as completed alongside COMPLETED.
-- Synthetic customer attributes and FX rates must be documented.

-- Validate FX coverage before publishing revenue views.
ASSERT (
  SELECT COUNT(*) = 0
  FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` o
  LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates` f
    ON o.order_date = f.rate_date
   AND o.currency = f.currency
  WHERE f.rate_to_usd IS NULL
) AS 'Missing FX rates: revenue views must not be published';

-- Shared order context: historical and current customer attributes.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context` AS
SELECT
  o.order_id,
  o.customer_id,
  o.product_id,
  o.quantity,
  o.order_date,
  o.order_timestamp,
  o.order_status,
  o.total_amount,
  o.currency,
  h.region AS historical_region,
  h.segment AS historical_segment,
  n.region AS current_region,
  n.segment AS current_segment,
  n.marketing_consent
FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` o
LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` h
  ON o.customer_id = h.customer_id
 AND o.order_timestamp >= h.effective_from
 AND (h.effective_to IS NULL OR o.order_timestamp < h.effective_to)
LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` n
  ON o.customer_id = n.customer_id
 AND n.is_current
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY o.order_id
  ORDER BY h.effective_from DESC
) = 1;

-- Shared USD conversion.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_order_revenue_usd` AS
SELECT
  o.*,
  o.total_amount * f.rate_to_usd AS revenue_usd
FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context` o
LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates` f
  ON o.order_date = f.rate_date
 AND o.currency = f.currency;

-- 1. Daily completed-order count and USD revenue by region.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_daily_completed_revenue_region` AS
SELECT
  order_date,
  COALESCE(historical_region, 'UNKNOWN') AS region,
  COUNT(DISTINCT order_id) AS completed_orders,
  SUM(revenue_usd) AS revenue_usd
FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_revenue_usd`
WHERE UPPER(order_status) IN ('COMPLETED', 'DELIVERED')
GROUP BY 1, 2;

-- 2. Customers with more than five orders in the last 30 days.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_customers_over_five_orders` AS
SELECT
  customer_id,
  COUNT(DISTINCT order_id) AS order_count
FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context`
WHERE order_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 29 DAY)
                     AND CURRENT_DATE()
GROUP BY customer_id
HAVING COUNT(DISTINCT order_id) > 5;

-- 3. Daily revenue growth, including days without orders.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_daily_revenue_growth` AS
WITH bounds AS (
  SELECT MIN(order_date) AS first_date,
         MAX(order_date) AS last_date
  FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context`
),
daily AS (
  SELECT order_date, SUM(revenue_usd) AS revenue_usd
  FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_revenue_usd`
  WHERE UPPER(order_status) IN ('COMPLETED', 'DELIVERED')
  GROUP BY order_date
),
calendar AS (
  SELECT d AS order_date
  FROM bounds,
  UNNEST(GENERATE_DATE_ARRAY(first_date, last_date)) AS d
),
filled AS (
  SELECT
    c.order_date,
    COALESCE(d.revenue_usd, 0) AS revenue_usd
  FROM calendar c
  LEFT JOIN daily d USING (order_date)
),
previous AS (
  SELECT *,
    LAG(revenue_usd) OVER (ORDER BY order_date) AS previous_revenue_usd
  FROM filled
)
SELECT
  order_date,
  revenue_usd,
  previous_revenue_usd,
  SAFE_DIVIDE(
    revenue_usd - previous_revenue_usd,
    previous_revenue_usd
  ) * 100 AS revenue_growth_pct
FROM previous;

-- 4. Top 10 products by monthly revenue, including ties.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_monthly_top_products` AS
WITH monthly AS (
  SELECT
    DATE_TRUNC(order_date, MONTH) AS order_month,
    product_id,
    SUM(revenue_usd) AS revenue_usd
  FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_revenue_usd`
  WHERE UPPER(order_status) IN ('COMPLETED', 'DELIVERED')
  GROUP BY 1, 2
),
ranked AS (
  SELECT *,
    RANK() OVER (
      PARTITION BY order_month
      ORDER BY revenue_usd DESC
    ) AS revenue_rank
  FROM monthly
)
SELECT *
FROM ranked
WHERE revenue_rank <= 10;

-- 5. Order/item reconciliation.
-- Exclude records until the eight-hour arrival grace window closes.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_order_item_reconciliation` AS
WITH orders AS (
  SELECT
    order_id,
    order_date,
    total_amount * f.rate_to_usd AS order_total_usd
  FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` o
  LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.fx_rates` f
    ON o.order_date = f.rate_date
   AND o.currency = f.currency
),
items AS (
  SELECT
    order_id,
    SUM(amount_usd) AS item_total_usd,
    COUNT(*) AS item_count,
    MAX(first_seen_date) AS last_item_date
  FROM `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items`
  GROUP BY order_id
)
SELECT
  COALESCE(o.order_id, i.order_id) AS order_id,
  o.order_date,
  o.order_total_usd,
  i.item_total_usd,
  COALESCE(i.item_count, 0) AS item_count,
  CASE
    WHEN o.order_id IS NULL THEN 'ORDER_PENDING'
    WHEN i.order_id IS NULL THEN 'ITEMS_PENDING'
    WHEN ABS(o.order_total_usd - i.item_total_usd) > 0.01
      THEN 'MISMATCH'
    ELSE 'MATCHED'
  END AS reconciliation_status
FROM orders o
FULL OUTER JOIN items i USING (order_id)
WHERE CURRENT_TIMESTAMP() >= TIMESTAMP_ADD(
  TIMESTAMP(DATE_ADD(
    COALESCE(o.order_date, i.last_item_date),
    INTERVAL 1 DAY
  )),
  INTERVAL 8 HOUR
)
AND (
  o.order_id IS NULL
  OR i.order_id IS NULL
  OR ABS(o.order_total_usd - i.item_total_usd) > 0.01
);

-- 6. Monthly revenue by historical and current region.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_monthly_revenue_region_comparison` AS
SELECT
  DATE_TRUNC(order_date, MONTH) AS order_month,
  COALESCE(historical_region, 'UNKNOWN') AS historical_region,
  COALESCE(current_region, 'UNKNOWN') AS current_region,
  SUM(revenue_usd) AS revenue_usd
FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_revenue_usd`
WHERE UPPER(order_status) IN ('COMPLETED', 'DELIVERED')
GROUP BY 1, 2, 3;

-- 7. Rolling 30-day repeat-purchase rate by customer segment.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_rolling_repeat_purchase_segment` AS
WITH bounds AS (
  SELECT MIN(order_date) AS first_date,
         MAX(order_date) AS last_date
  FROM `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context`
),
calendar AS (
  SELECT d AS report_date
  FROM bounds,
  UNNEST(GENERATE_DATE_ARRAY(first_date, last_date)) AS d
),
customer_orders AS (
  SELECT
    cal.report_date,
    COALESCE(o.current_segment, 'UNKNOWN') AS segment,
    o.customer_id,
    COUNT(DISTINCT o.order_id) AS order_count
  FROM calendar cal
  JOIN `ecommerce-de-assessment.ecommerce_dev_marts.v_order_context` o
    ON o.order_date BETWEEN DATE_SUB(cal.report_date, INTERVAL 29 DAY)
                        AND cal.report_date
  GROUP BY 1, 2, 3
)
SELECT
  report_date,
  segment,
  COUNT(*) AS purchasing_customers,
  COUNTIF(order_count >= 2) AS repeat_customers,
  SAFE_DIVIDE(
    COUNTIF(order_count >= 2),
    COUNT(*)
  ) * 100 AS repeat_purchase_rate_pct
FROM customer_orders
GROUP BY 1, 2;

-- 8. Marketing audience: current consent only, no raw PII.
CREATE OR REPLACE VIEW `ecommerce-de-assessment.ecommerce_dev_marts.v_marketing_audience` AS
SELECT
  customer_id,
  region,
  segment
FROM `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
WHERE is_current
  AND UPPER(marketing_consent) = 'Y';

-- Validate that all eight required views exist.
SELECT
  table_name
FROM `ecommerce-de-assessment.ecommerce_dev_marts.INFORMATION_SCHEMA.VIEWS`
WHERE table_name IN (
  'v_daily_completed_revenue_region',
  'v_customers_over_five_orders',
  'v_daily_revenue_growth',
  'v_monthly_top_products',
  'v_order_item_reconciliation',
  'v_monthly_revenue_region_comparison',
  'v_rolling_repeat_purchase_segment',
  'v_marketing_audience'
)
ORDER BY table_name;
