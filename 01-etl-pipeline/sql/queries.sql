-- ============================================================================
-- Useful SQL Queries for Sales Data Warehouse
-- ============================================================================
-- Collection of commonly used queries for analytics and reporting
-- ============================================================================

-- ============================================================================
-- Sales Performance Queries
-- ============================================================================

-- Total sales by month
SELECT
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.revenue) AS total_revenue,
    SUM(fs.profit) AS total_profit,
    AVG(fs.revenue) AS average_order_value
FROM fact_sales fs
JOIN dim_date d ON fs.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- Top 10 products by revenue
SELECT
    p.product_name,
    p.product_category,
    p.brand,
    COUNT(fs.order_id) AS total_orders,
    SUM(fs.quantity) AS total_quantity,
    SUM(fs.revenue) AS total_revenue,
    SUM(fs.profit) AS total_profit
FROM fact_sales fs
JOIN dim_product p ON fs.product_key = p.product_key
GROUP BY p.product_key, p.product_name, p.product_category, p.brand
ORDER BY total_revenue DESC
LIMIT 10;

-- Sales by region
SELECT
    s.region,
    s.country,
    s.city,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.revenue) AS total_revenue,
    SUM(fs.profit) AS total_profit
FROM fact_sales fs
JOIN dim_store s ON fs.store_key = s.store_key
GROUP BY s.region, s.country, s.city
ORDER BY total_revenue DESC;

-- ============================================================================
-- Customer Analytics
-- ============================================================================

-- Customer lifetime value (CLV)
SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    c.tier,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.revenue) AS total_revenue,
    AVG(fs.revenue) AS avg_order_value,
    MIN(fs.order_date) AS first_purchase,
    MAX(fs.order_date) AS last_purchase,
    EXTRACT(DAY FROM (MAX(fs.order_date) - MIN(fs.order_date))) AS days_as_customer
FROM fact_sales fs
JOIN dim_customer c ON fs.customer_key = c.customer_key AND c.is_current = TRUE
GROUP BY c.customer_id, c.customer_name, c.segment, c.tier
ORDER BY total_revenue DESC;

-- Repeat purchase rate
WITH customer_orders AS (
    SELECT
        c.customer_id,
        COUNT(DISTINCT fs.order_id) AS order_count
    FROM fact_sales fs
    JOIN dim_customer c ON fs.customer_key = c.customer_key AND c.is_current = TRUE
    GROUP BY c.customer_id
)
SELECT
    CASE
        WHEN order_count > 1 THEN 'Repeat Customer'
        ELSE 'One-time Customer'
    END AS customer_type,
    COUNT(*) AS customer_count,
    COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS percentage
FROM customer_orders
GROUP BY customer_type;

-- Customer segmentation analysis
SELECT
    segment,
    tier,
    COUNT(*) AS customer_count,
    SUM(total_revenue) AS segment_revenue,
    AVG(total_revenue) AS avg_clv,
    AVG(total_orders) AS avg_orders_per_customer
FROM mv_customer_segments
GROUP BY segment, tier
ORDER BY segment_revenue DESC;

-- ============================================================================
-- Trend Analysis
-- ============================================================================

-- Revenue trend with moving average
WITH daily_revenue AS (
    SELECT
        fs.order_date,
        SUM(fs.revenue) AS daily_total
    FROM fact_sales fs
    GROUP BY fs.order_date
)
SELECT
    order_date,
    daily_total,
    AVG(daily_total) OVER (
        ORDER BY order_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS moving_avg_7day
FROM daily_revenue
ORDER BY order_date;

-- Year-over-year growth
WITH monthly_sales AS (
    SELECT
        d.year,
        d.month,
        SUM(fs.revenue) AS monthly_revenue
    FROM fact_sales fs
    JOIN dim_date d ON fs.date_key = d.date_key
    GROUP BY d.year, d.month
)
SELECT
    year,
    month,
    monthly_revenue,
    LAG(monthly_revenue, 12) OVER (ORDER BY year, month) AS same_month_last_year,
    CASE
        WHEN LAG(monthly_revenue, 12) OVER (ORDER BY year, month) > 0
        THEN ((monthly_revenue - LAG(monthly_revenue, 12) OVER (ORDER BY year, month)) /
              LAG(monthly_revenue, 12) OVER (ORDER BY year, month) * 100)
        ELSE NULL
    END AS yoy_growth_percentage
FROM monthly_sales
ORDER BY year, month;

-- ============================================================================
-- Product Performance
-- ============================================================================

-- Product category performance
SELECT
    p.product_category,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.quantity) AS total_quantity,
    SUM(fs.revenue) AS total_revenue,
    SUM(fs.profit) AS total_profit,
    SUM(fs.profit) / SUM(fs.revenue) * 100 AS profit_margin_percentage
FROM fact_sales fs
JOIN dim_product p ON fs.product_key = p.product_key
GROUP BY p.product_category
ORDER BY total_revenue DESC;

-- Product affinity (products frequently bought together)
WITH product_pairs AS (
    SELECT
        p1.product_id AS product_1,
        p2.product_id AS product_2,
        p1.product_name AS product_1_name,
        p2.product_name AS product_2_name,
        COUNT(*) AS times_bought_together
    FROM fact_sales fs1
    JOIN fact_sales fs2 ON fs1.order_id = fs2.order_id AND fs1.product_key < fs2.product_key
    JOIN dim_product p1 ON fs1.product_key = p1.product_key
    JOIN dim_product p2 ON fs2.product_key = p2.product_key
    GROUP BY p1.product_id, p2.product_id, p1.product_name, p2.product_name
)
SELECT *
FROM product_pairs
ORDER BY times_bought_together DESC
LIMIT 20;

-- ============================================================================
-- Time-based Analysis
-- ============================================================================

-- Sales by day of week
SELECT
    d.day_name,
    COUNT(DISTINCT fs.order_id) AS total_orders,
    SUM(fs.revenue) AS total_revenue,
    AVG(fs.revenue) AS avg_revenue_per_order
FROM fact_sales fs
JOIN dim_date d ON fs.date_key = d.date_key
GROUP BY d.day_of_week, d.day_name
ORDER BY d.day_of_week;

-- Hourly sales pattern (assuming you have time data)
-- This is a template if you add time to your fact table
-- SELECT
--     EXTRACT(HOUR FROM fs.order_timestamp) AS hour_of_day,
--     COUNT(*) AS total_orders,
--     SUM(fs.revenue) AS total_revenue
-- FROM fact_sales fs
-- GROUP BY hour_of_day
-- ORDER BY hour_of_day;

-- Seasonal trends
SELECT
    d.quarter,
    d.year,
    SUM(fs.revenue) AS quarterly_revenue,
    COUNT(DISTINCT fs.order_id) AS total_orders
FROM fact_sales fs
JOIN dim_date d ON fs.date_key = d.date_key
GROUP BY d.quarter, d.year
ORDER BY d.year, d.quarter;

-- ============================================================================
-- Performance Indicators
-- ============================================================================

-- Key Performance Indicators (KPIs)
WITH metrics AS (
    SELECT
        COUNT(DISTINCT fs.order_id) AS total_orders,
        SUM(fs.revenue) AS total_revenue,
        SUM(fs.profit) AS total_profit,
        COUNT(DISTINCT fs.customer_key) AS active_customers,
        AVG(fs.revenue) AS avg_order_value,
        SUM(fs.quantity) AS total_items_sold
    FROM fact_sales fs
    WHERE fs.order_date >= CURRENT_DATE - INTERVAL '30 days'
)
SELECT
    'Last 30 Days' AS period,
    total_orders,
    total_revenue,
    total_profit,
    active_customers,
    avg_order_value,
    total_items_sold,
    total_revenue / NULLIF(active_customers, 0) AS revenue_per_customer
FROM metrics;

-- Conversion funnel (if you have web traffic data)
-- This is a template for funnel analysis
-- WITH funnel AS (
--     SELECT
--         COUNT(DISTINCT session_id) AS visitors,
--         COUNT(DISTINCT CASE WHEN view_product THEN session_id END) AS product_views,
--         COUNT(DISTINCT CASE WHEN add_to_cart THEN session_id END) AS cart_additions,
--         COUNT(DISTINCT CASE WHEN purchase THEN order_id END) AS purchases
--     FROM web_events
--     WHERE event_date >= CURRENT_DATE - INTERVAL '7 days'
-- )
-- SELECT
--     visitors,
--     product_views,
--     cart_additions,
--     purchases,
--     product_views * 100.0 / NULLIF(visitors, 0) AS browse_to_view_rate,
--     cart_additions * 100.0 / NULLIF(product_views, 0) AS view_to_cart_rate,
--     purchases * 100.0 / NULLIF(cart_additions, 0) AS cart_to_purchase_rate
-- FROM funnel;

-- ============================================================================
-- Anomaly Detection
-- ============================================================================

-- Find unusual sales spikes (statistical outliers)
WITH daily_stats AS (
    SELECT
        order_date,
        SUM(revenue) AS daily_revenue,
        AVG(SUM(revenue)) OVER () AS avg_daily_revenue,
        STDDEV(SUM(revenue)) OVER () AS stddev_daily_revenue
    FROM fact_sales
    GROUP BY order_date
)
SELECT
    order_date,
    daily_revenue,
    avg_daily_revenue,
    stddev_daily_revenue,
    ABS(daily_revenue - avg_daily_revenue) / NULLIF(stddev_daily_revenue, 0) AS z_score
FROM daily_stats
WHERE ABS(daily_revenue - avg_daily_revenue) / NULLIF(stddev_daily_revenue, 0) > 2
ORDER BY order_date;

-- Find declining products
WITH product_trend AS (
    SELECT
        p.product_id,
        p.product_name,
        SUM(CASE WHEN d.date >= CURRENT_DATE - INTERVAL '3 months' THEN fs.revenue ELSE 0 END) AS revenue_recent,
        SUM(CASE WHEN d.date >= CURRENT_DATE - INTERVAL '6 months'
                  AND d.date < CURRENT_DATE - INTERVAL '3 months' THEN fs.revenue ELSE 0 END) AS revenue_previous
    FROM fact_sales fs
    JOIN dim_product p ON fs.product_key = p.product_key
    JOIN dim_date d ON fs.date_key = d.date_key
    WHERE d.date >= CURRENT_DATE - INTERVAL '6 months'
    GROUP BY p.product_id, p.product_name
)
SELECT
    product_id,
    product_name,
    revenue_recent,
    revenue_previous,
    CASE
        WHEN revenue_previous > 0
        THEN ((revenue_recent - revenue_previous) / revenue_previous * 100)
        ELSE NULL
    END AS growth_percentage
FROM product_trend
WHERE revenue_previous > 0
ORDER BY growth_percentage ASC
LIMIT 10;

-- ============================================================================
-- Maintenance Queries
-- ============================================================================

-- Check for data quality issues
-- Find orders with null revenue
SELECT COUNT(*) AS null_revenue_count
FROM fact_sales
WHERE revenue IS NULL;

-- Find orphaned records (foreign key issues)
SELECT 'Orphaned customer_keys' AS issue, COUNT(*) AS count
FROM fact_sales fs
LEFT JOIN dim_customer dc ON fs.customer_key = dc.customer_key
WHERE dc.customer_key IS NULL

UNION ALL

SELECT 'Orphaned product_keys' AS issue, COUNT(*) AS count
FROM fact_sales fs
LEFT JOIN dim_product dp ON fs.product_key = dp.product_key
WHERE dp.product_key IS NULL;

-- Check for duplicate orders
SELECT order_id, COUNT(*) AS duplicate_count
FROM fact_sales
GROUP BY order_id
HAVING COUNT(*) > 1;
