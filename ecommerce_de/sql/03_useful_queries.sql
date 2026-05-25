-- ================================================================
-- FILE: 03_useful_queries.sql
-- PURPOSE: Useful queries for reporting and interviews
-- These answer real business questions interviewers love to ask
-- ================================================================

USE ecommerce_de;
GO

-- ================================================================
-- QUERY 1: Revenue by category (current month)
-- Skill: GROUP BY, SUM, WHERE with date filter
-- ================================================================
SELECT
    p.category,
    COUNT(DISTINCT o.order_id)   AS num_orders,
    SUM(oi.quantity)             AS units_sold,
    SUM(oi.total_price)          AS total_revenue,
    AVG(oi.total_price)          AS avg_item_value
FROM staging.orders o
JOIN staging.order_items oi ON o.order_id    = oi.order_id
JOIN staging.products    p  ON oi.product_id = p.product_id
WHERE o.status IN ('delivered', 'confirmed', 'shipped')
  AND YEAR(o.order_date)  = YEAR(GETDATE())
  AND MONTH(o.order_date) = MONTH(GETDATE())
GROUP BY p.category
ORDER BY total_revenue DESC;
GO

-- ================================================================
-- QUERY 2: Top 10 customers by lifetime value
-- Skill: JOIN, GROUP BY, TOP, ORDER BY
-- ================================================================
SELECT TOP 10
    c.customer_id,
    c.first_name + ' ' + c.last_name  AS customer_name,
    c.email,
    c.is_premium,
    c.customer_segment,
    COUNT(o.order_id)                  AS total_orders,
    SUM(o.total_amount)                AS lifetime_value,
    AVG(o.total_amount)                AS avg_order_value,
    MIN(o.order_date)                  AS first_order,
    MAX(o.order_date)                  AS latest_order
FROM staging.customers c
JOIN staging.orders o ON c.customer_id = o.customer_id
WHERE o.status != 'cancelled'
GROUP BY
    c.customer_id, c.first_name, c.last_name,
    c.email, c.is_premium, c.customer_segment
ORDER BY lifetime_value DESC;
GO

-- ================================================================
-- QUERY 3: Product performance with category rank
-- Skill: Window function RANK() OVER (PARTITION BY ORDER BY)
-- ================================================================
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    p.price,
    COALESCE(SUM(oi.quantity),    0) AS units_sold,
    COALESCE(SUM(oi.total_price), 0) AS total_revenue,
    COUNT(DISTINCT oi.order_id)      AS num_orders,
    RANK() OVER (
        PARTITION BY p.category
        ORDER BY COALESCE(SUM(oi.total_price), 0) DESC
    ) AS rank_in_category,
    -- Running total within category
    SUM(COALESCE(SUM(oi.total_price), 0)) OVER (
        PARTITION BY p.category
        ORDER BY COALESCE(SUM(oi.total_price), 0) DESC
        ROWS UNBOUNDED PRECEDING
    ) AS cumulative_revenue_in_category
FROM staging.products p
LEFT JOIN staging.order_items oi ON p.product_id = oi.product_id
LEFT JOIN staging.orders o       ON oi.order_id  = o.order_id
    AND o.status IN ('delivered', 'confirmed', 'shipped')
GROUP BY p.product_id, p.product_name, p.category, p.brand, p.price
ORDER BY p.category, rank_in_category;
GO

-- ================================================================
-- QUERY 4: Order funnel with conversion rates
-- Skill: GROUP BY, ROUND, window SUM for percentage
-- ================================================================
SELECT
    status,
    COUNT(*)                                                AS order_count,
    SUM(total_amount)                                       AS total_revenue,
    AVG(total_amount)                                       AS avg_order_value,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)     AS pct_of_all_orders
FROM staging.orders
GROUP BY status
ORDER BY order_count DESC;
GO

-- ================================================================
-- QUERY 5: Daily revenue trend (last 30 days)
-- Skill: CAST to date, GROUP BY date, ORDER BY date
-- ================================================================
SELECT
    CAST(order_date AS DATE)   AS order_day,
    COUNT(order_id)            AS num_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    SUM(total_amount)          AS daily_revenue,
    AVG(total_amount)          AS avg_order_value
FROM staging.orders
WHERE order_date >= DATEADD(DAY, -30, GETDATE())
  AND status != 'cancelled'
GROUP BY CAST(order_date AS DATE)
ORDER BY order_day;
GO

-- ================================================================
-- QUERY 6: Customers who ordered in last 7 days but never before
-- Skill: EXISTS, NOT EXISTS, subquery, date filter
-- ================================================================
SELECT
    c.customer_id,
    c.first_name + ' ' + c.last_name AS customer_name,
    c.email,
    MIN(o.order_date)                AS first_order_date,
    SUM(o.total_amount)              AS total_spent
FROM staging.customers c
JOIN staging.orders o ON c.customer_id = o.customer_id
WHERE o.order_date >= DATEADD(DAY, -7, GETDATE())
  AND NOT EXISTS (
      SELECT 1 FROM staging.orders o2
      WHERE o2.customer_id = c.customer_id
        AND o2.order_date < DATEADD(DAY, -7, GETDATE())
  )
GROUP BY c.customer_id, c.first_name, c.last_name, c.email
ORDER BY total_spent DESC;
GO

-- ================================================================
-- QUERY 7: Products with high sales but low stock (reorder alert)
-- Skill: HAVING, WHERE, threshold conditions
-- ================================================================
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.stock_qty,
    COALESCE(SUM(oi.quantity), 0) AS units_sold_30_days,
    COALESCE(SUM(oi.total_price), 0) AS revenue_30_days,
    CASE
        WHEN p.stock_qty = 0 THEN 'OUT OF STOCK'
        WHEN p.stock_qty < 10 THEN 'CRITICAL'
        WHEN p.stock_qty < 50 THEN 'LOW'
        ELSE 'OK'
    END AS stock_status
FROM staging.products p
LEFT JOIN staging.order_items oi ON p.product_id = oi.product_id
LEFT JOIN staging.orders o       ON oi.order_id  = o.order_id
    AND o.order_date >= DATEADD(DAY, -30, GETDATE())
    AND o.status IN ('delivered', 'confirmed', 'shipped')
WHERE p.is_active = 1
GROUP BY p.product_id, p.product_name, p.category, p.stock_qty
HAVING COALESCE(SUM(oi.quantity), 0) > 5   -- Only products with meaningful sales
ORDER BY stock_qty ASC, units_sold_30_days DESC;
GO

-- ================================================================
-- QUERY 8: Month-over-month revenue growth
-- Skill: CTE, LAG window function, percentage change
-- ================================================================
WITH monthly_revenue AS (
    SELECT
        YEAR(order_date)  AS yr,
        MONTH(order_date) AS mo,
        SUM(total_amount) AS monthly_revenue
    FROM staging.orders
    WHERE status IN ('delivered', 'confirmed', 'shipped')
    GROUP BY YEAR(order_date), MONTH(order_date)
)
SELECT
    yr,
    mo,
    monthly_revenue,
    LAG(monthly_revenue) OVER (ORDER BY yr, mo) AS prev_month_revenue,
    ROUND(
        (monthly_revenue - LAG(monthly_revenue) OVER (ORDER BY yr, mo))
        / NULLIF(LAG(monthly_revenue) OVER (ORDER BY yr, mo), 0) * 100
    , 2) AS mom_growth_pct
FROM monthly_revenue
ORDER BY yr, mo;
GO
