{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='order_line_id',
        tags=['marts', 'core', 'hourly'],
        partition_by=['order_date']
    )
}}

/**
  Orders fact table

  Core transactional fact table containing order line items.
  Supports sales analytics, revenue reporting, and customer analysis.

  Grain: One row per order line item

  Updates: Incremental, based on order_date
*/

WITH orders AS (
    SELECT
        -- Surrogate key (composite)
        {{ dbt_utils.generate_surrogate_key(['order_id', 'product_id']) }} AS order_line_id,

        -- Foreign keys (will be resolved later)
        order_id,
        customer_id,
        product_id,

        -- Dimensions
        order_date,
        ship_date,

        -- Date parts for filtering
        DATE_TRUNC('year', order_date)::DATE AS fiscal_year,
        DATE_TRUNC('quarter', order_date)::DATE AS fiscal_quarter,
        DATE_TRUNC('month', order_date)::DATE AS fiscal_month,
        EXTRACT(YEAR FROM order_date) AS year_num,
        EXTRACT(MONTH FROM order_date) AS month_num,
        EXTRACT(QUARTER FROM order_date) AS quarter_num,

        -- Measures
        quantity,
        unit_price,
        discount,
        revenue,
        list_price,
        (list_price - revenue) AS discount_amount,

        -- Shipping metrics
        CASE
            WHEN ship_date IS NULL THEN NULL
            ELSE EXTRACT(DAY FROM (ship_date - order_date))
        END AS shipping_days,

        -- Time-based metrics
        EXTRACT(DOW FROM order_date) AS day_of_week_num,
        CASE
            WHEN EXTRACT(DOW FROM order_date) IN (0, 6) THEN TRUE
            ELSE FALSE
        END AS is_weekend,

        -- Order size classification
        CASE
            WHEN revenue < 50 THEN 'Small'
            WHEN revenue < 200 THEN 'Medium'
            WHEN revenue < 500 THEN 'Large'
            ELSE 'Extra Large'
        END AS order_size,

        -- Metadata
        shipping_speed,
        quality_flag,
        created_at,
        updated_at

    FROM {{ ref('stg_orders') }}

    -- Incremental filter
    {% if is_incremental() %}
    WHERE order_date > (
        SELECT COALESCE(MAX(order_date), '1900-01-01'::DATE)
        FROM {{ this }}
    )
    {% endif %}
),

enriched AS (
    SELECT
        o.*,

        -- Add customer metrics (for analysis)
        cm.total_orders AS customer_total_orders,
        cm.total_revenue AS customer_total_revenue,
        cm.customer_segment,
        cm.customer_tier,
        cm.rfm_score,

        -- Add product info
        p.product_name,
        p.product_category,
        p.brand,
        p.price_tier,
        p.margin_category

    FROM orders o
    LEFT JOIN {{ ref('int_customer_metrics') }} cm
        ON o.customer_id = cm.customer_id
    LEFT JOIN {{ ref('stg_products') }} p
        ON o.product_id = p.product_id
)

SELECT *
FROM enriched
