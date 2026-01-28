{{
    config(
        materialized='table',
        tags=['marts', 'core', 'daily']
    )
}}

/**
  Customers dimension table

  Slowly changing dimension (SCD Type 2) for customers.
  Tracks customer attributes and changes over time.

  SCD Type 2: Full history of changes
  */

WITH customer_base AS (
    SELECT
        customer_id,
        customer_name,
        email,
        phone,
        country,
        city,
        region,
        first_order_date,
        last_order_date,
        days_as_customer,
        days_since_last_order,
        total_orders,
        total_revenue,
        avg_order_value,
        recency_score,
        frequency_score,
        monetary_score,
        rfm_score,
        customer_segment,
        customer_tier
    FROM {{ ref('int_customer_metrics') }}
),

customer_attributes AS (
    SELECT
        customer_id,
        first_name,
        last_name,
        customer_status,
        is_current,
        created_at,
        updated_at
    FROM {{ ref('stg_customers') }}
),

enriched AS (
    SELECT
        -- Surrogate key
        {{ dbt_utils.surrogate_key(['c.customer_id', 'c.updated_at'::TEXT]) }} AS customer_key,

        -- Natural key
        c.customer_id,

        -- Customer attributes
        c.customer_name,
        c.first_name,
        c.last_name,
        c.email,
        c.phone,
        c.country,
        c.city,
        c.region,
        c.customer_status,

        -- Metrics (current values)
        m.total_orders,
        m.total_revenue,
        m.avg_order_value,
        m.days_as_customer,
        m.days_since_last_order,

        -- Scores
        m.recency_score,
        m.frequency_score,
        m.monetary_score,
        m.rfm_score,

        -- Segmentation
        m.customer_segment,
        m.customer_tier,

        -- Dates
        m.first_order_date,
        m.last_order_date,
        c.created_at,
        c.updated_at,

        -- SCD Type 2 tracking
        c.updated_at AS valid_from,
        CASE
            WHEN c.is_current IS NULL OR c.is_current = TRUE
            THEN CAST('2099-12-31' AS DATE)
            ELSE LEAD(c.updated_at) OVER (PARTITION BY c.customer_id ORDER BY c.updated_at) - INTERVAL '1 day'
        END AS valid_to,
        COALESCE(c.is_current, TRUE) AS is_current

    FROM customer_base m
    INNER JOIN customer_attributes c
        ON m.customer_id = c.customer_id
)

SELECT *
FROM enriched
ORDER BY customer_id, valid_from
