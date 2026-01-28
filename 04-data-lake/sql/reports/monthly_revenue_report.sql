-- ============================================================================
-- Monthly Revenue Report
-- Athena query for monthly revenue analysis
-- ============================================================================

-- Parameters
-- Replace :year and :month with desired values

WITH monthly_sales AS (
    SELECT
        DATE(order_date) AS order_date,
        customer_id,
        product_id,
        quantity,
        unit_price,
        discount,
        revenue,
        country,
        product_category
    FROM processed_sales
    WHERE year = '2024'  -- Filter by partition
      AND month = '01'    -- Filter by partition
),

revenue_by_day AS (
    SELECT
        order_date,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(DISTINCT customer_id) AS unique_customers,
        SUM(quantity) AS total_quantity,
        SUM(revenue) AS gross_revenue,
        SUM(revenue * discount / 100) AS total_discount,
        SUM(revenue * (1 - discount / 100)) AS net_revenue,
        AVG(revenue) AS avg_order_value
    FROM monthly_sales
    GROUP BY order_date
),

revenue_by_country AS (
    SELECT
        country,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(DISTINCT customer_id) AS unique_customers,
        SUM(revenue) AS gross_revenue,
        SUM(revenue * (1 - discount / 100)) AS net_revenue,
        RANK() OVER (ORDER BY SUM(revenue) DESC) AS revenue_rank
    FROM monthly_sales
    GROUP BY country
),

revenue_by_category AS (
    SELECT
        product_category,
        COUNT(DISTINCT order_id) AS total_orders,
        SUM(quantity) AS total_quantity,
        SUM(revenue) AS gross_revenue,
        SUM(revenue * (1 - discount / 100)) AS net_revenue,
        RANK() OVER (ORDER BY SUM(revenue) DESC) AS revenue_rank
    FROM monthly_sales
    GROUP BY product_category
),

top_customers AS (
    SELECT
        customer_id,
        customer_name,
        COUNT(DISTINCT order_id) AS total_orders,
        SUM(quantity) AS total_quantity,
        SUM(revenue) AS total_revenue,
        AVG(revenue) AS avg_order_value,
        RANK() OVER (ORDER BY SUM(revenue) DESC) AS revenue_rank
    FROM monthly_sales
    GROUP BY customer_id, customer_name
    ORDER BY total_revenue DESC
    LIMIT 10
)

-- Main report
SELECT * FROM revenue_by_day
ORDER BY order_date;

-- Country breakdown
SELECT * FROM revenue_by_country
ORDER BY gross_revenue DESC;

-- Category breakdown
SELECT * FROM revenue_by_category
ORDER BY gross_revenue DESC;

-- Top customers
SELECT * FROM top_customers;

-- Summary statistics
SELECT
    'Total Revenue' AS metric,
    SUM(net_revenue) AS value
FROM revenue_by_day
UNION ALL
SELECT
    'Total Orders' AS metric,
    COUNT(*) AS value
FROM monthly_sales
UNION ALL
SELECT
    'Unique Customers' AS metric,
    COUNT(DISTINCT customer_id) AS value
FROM monthly_sales
UNION ALL
SELECT
    'Average Order Value' AS metric,
    AVG(revenue) AS value
FROM monthly_sales;
