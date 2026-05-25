-- ================================================================
-- FILE: 02_gold_views.sql
-- PURPOSE: SQL Server views that replicate the Gold layer logic
-- These are what Power BI / Tableau connect to for dashboards
-- ================================================================

USE ecommerce_de;
GO

-- ================================================================
-- VIEW 1: Daily Sales Summary
-- Answers: How much revenue per category per day?
-- ================================================================
CREATE OR ALTER VIEW gold.vw_daily_sales_summary AS
SELECT
    YEAR(o.order_date)               AS order_year,
    MONTH(o.order_date)              AS order_month,
    DAY(o.order_date)                AS order_day,
    p.category,
    COUNT(DISTINCT o.order_id)       AS num_orders,
    SUM(oi.quantity)                 AS total_units_sold,
    SUM(oi.total_price)              AS total_revenue,
    AVG(oi.total_price)              AS avg_item_value,
    COUNT(DISTINCT o.customer_id)    AS unique_customers
FROM staging.orders o
JOIN staging.order_items oi ON o.order_id    = oi.order_id
JOIN staging.products    p  ON oi.product_id = p.product_id
WHERE o.status IN ('delivered','confirmed','shipped')
GROUP BY
    YEAR(o.order_date),
    MONTH(o.order_date),
    DAY(o.order_date),
    p.category;
GO

-- ================================================================
-- VIEW 2: Customer 360
-- Answers: Who are our customers and how valuable are they?
-- ================================================================
CREATE OR ALTER VIEW gold.vw_customer_360 AS
SELECT
    c.customer_id,
    c.first_name + ' ' + c.last_name  AS full_name,
    c.email,
    c.city,
    c.country,
    c.is_premium,
    c.customer_segment,
    COUNT(DISTINCT o.order_id)         AS total_orders,
    SUM(o.total_amount)                AS total_spent,
    AVG(o.total_amount)                AS avg_order_value,
    MIN(o.order_date)                  AS first_order_date,
    MAX(o.order_date)                  AS last_order_date,
    SUM(CASE WHEN o.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_orders
FROM staging.customers c
LEFT JOIN staging.orders o ON c.customer_id = o.customer_id
GROUP BY
    c.customer_id, c.first_name, c.last_name,
    c.email, c.city, c.country, c.is_premium, c.customer_segment;
GO

-- ================================================================
-- VIEW 3: Product Performance
-- Answers: Which products sell the most?
-- ================================================================
CREATE OR ALTER VIEW gold.vw_product_performance AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    p.price,
    p.discounted_price,
    p.stock_qty,
    COALESCE(SUM(oi.quantity),   0)  AS units_sold,
    COALESCE(SUM(oi.total_price),0)  AS total_revenue,
    COUNT(DISTINCT oi.order_id)      AS num_orders,
    RANK() OVER (
        PARTITION BY p.category
        ORDER BY SUM(oi.total_price) DESC
    )                                AS revenue_rank_in_category
FROM staging.products p
LEFT JOIN staging.order_items oi ON p.product_id = oi.product_id
LEFT JOIN staging.orders o ON oi.order_id = o.order_id
    AND o.status IN ('delivered','confirmed','shipped')
GROUP BY
    p.product_id, p.product_name, p.category, p.brand,
    p.price, p.discounted_price, p.stock_qty;
GO

-- ================================================================
-- VIEW 4: Order Funnel
-- Answers: Where do orders drop off?
-- ================================================================
CREATE OR ALTER VIEW gold.vw_order_funnel AS
SELECT
    status,
    COUNT(*)                                            AS order_count,
    SUM(total_amount)                                   AS total_revenue,
    AVG(total_amount)                                   AS avg_order_value,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_total
FROM staging.orders
GROUP BY status;
GO

-- ================================================================
-- USEFUL QUERIES: Copy-paste these in interviews
-- ================================================================

-- Top 5 customers by spend
-- SELECT TOP 5 full_name, total_spent, total_orders, customer_segment
-- FROM gold.vw_customer_360
-- ORDER BY total_spent DESC;

-- Revenue by category this month
-- SELECT category, total_revenue, num_orders
-- FROM gold.vw_daily_sales_summary
-- WHERE order_year = YEAR(GETDATE()) AND order_month = MONTH(GETDATE())
-- ORDER BY total_revenue DESC;

-- Products with low stock but high sales
-- SELECT product_name, stock_qty, units_sold, total_revenue
-- FROM gold.vw_product_performance
-- WHERE stock_qty < 50 AND units_sold > 10
-- ORDER BY total_revenue DESC;
