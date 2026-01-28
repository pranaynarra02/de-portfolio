{{
    config(
        materialized='table',
        tags=['marts', 'finance', 'daily']
    )
}}

/**
  Revenue summary fact table

  Aggregated revenue metrics by date, product, and region.
  Pre-aggregated for faster querying of common reports.

  Grain: One row per date / product / region
*/

WITH daily_revenue AS (
    SELECT
        -- Date dimensions
        order_date,
        DATE_TRUNC('week', order_date)::DATE AS week_date,
        DATE_TRUNC('month', order_date)::DATE AS month_date,
        DATE_TRUNC('quarter', order_date)::DATE AS quarter_date,
        DATE_TRUNC('year', order_date)::DATE AS year_date,

        -- Product dimensions
        product_id,
        product_category,
        product_subcategory,
        brand,
        price_tier,
        margin_category,

        -- Customer/region dimensions
        region,
        country,
        customer_segment,
        customer_tier,

        -- Order metrics
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(*) AS total_line_items,
        SUM(quantity) AS total_quantity,
        SUM(revenue) AS gross_revenue,
        SUM(list_price) AS list_revenue,
        SUM(discount_amount) AS total_discount,

        -- Business logic
        AVG(revenue) AS avg_order_revenue,
        AVG(quantity) AS avg_order_quantity,
        AVG(discount) AS avg_discount_pct,

        -- New vs existing customers
        COUNT(DISTINCT CASE
            WHEN order_date = first_order_date THEN customer_id
        END) AS new_customer_orders,
        COUNT(DISTINCT CASE
            WHEN order_date > first_order_date THEN customer_id
        END) AS existing_customer_orders,

        -- Weekend vs weekday
        COUNT(DISTINCT CASE WHEN is_weekend THEN order_id END) AS weekend_orders,
        COUNT(DISTINCT CASE WHEN NOT is_weekend THEN order_id END) AS weekday_orders

    FROM {{ ref('fct_orders') }}
    GROUP BY
        order_date,
        product_id,
        product_category,
        product_subcategory,
        brand,
        price_tier,
        margin_category,
        region,
        country,
        customer_segment,
        customer_tier
),

enriched AS (
    SELECT
        -- Dimensions
        order_date,
        week_date,
        month_date,
        quarter_date,
        year_date,
        product_id,
        product_category,
        brand,
        price_tier,
        margin_category,
        region,
        customer_segment,
        customer_tier,

        -- Metrics
        total_orders,
        total_line_items,
        total_quantity,
        gross_revenue,
        total_discount,
        avg_order_revenue,
        avg_order_quantity,
        avg_discount_pct,

        -- Profitability
        gross_revenue - total_discount AS net_revenue,
        gross_revenue * 0.7 AS estimated_cost,  -- Assuming 30% margin
        gross_revenue * 0.3 AS estimated_profit,

        -- Customer acquisition
        new_customer_orders,
        existing_customer_orders,
        new_customer_orders::DECIMAL / NULLIF(total_orders, 0) AS new_customer_ratio,

        -- Weekend analysis
        weekend_orders,
        weekday_orders,
        weekend_orders::DECIMAL / NULLIF(total_orders, 0) AS weekend_order_ratio,

        -- Period identifiers
        EXTRACT(YEAR FROM order_date) AS fiscal_year,
        EXTRACT(QUARTER FROM order_date) AS fiscal_quarter,
        EXTRACT(MONTH FROM order_date) AS fiscal_month,
        EXTRACT(WEEK FROM order_date) AS fiscal_week

    FROM daily_revenue
)

SELECT *
FROM enriched
ORDER BY order_date, product_category, region
