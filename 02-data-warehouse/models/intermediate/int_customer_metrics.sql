{{
    config(
        materialized='table',
        tags=['intermediate', 'daily']
    )
}}

/**
  Customer metrics intermediate model

  Calculates key customer-level metrics:
  - Total orders and revenue
  - Average order value
  - Purchase frequency
  - Customer lifetime value (CLV)
  - Recency, Frequency, Monetary (RFM) scores

  Used by: dim_customers, fct_customer_segmentation
*/

WITH customer_orders AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(order_id) AS total_items,
        SUM(quantity) AS total_quantity,
        SUM(revenue) AS total_revenue,
        SUM(list_price) AS total_list_price,
        SUM(list_price - revenue) AS total_discount_amount,
        MIN(order_date) AS first_order_date,
        MAX(order_date) AS last_order_date,
        AVG(revenue) AS avg_order_value,
        AVG(quantity) AS avg_items_per_order,

        -- Order date differences for frequency calculation
        EXTRACT(DAY FROM (MAX(order_date) - MIN(order_date))) AS days_as_customer,
        EXTRACT(DAY FROM (CURRENT_DATE - MAX(order_date))) AS days_since_last_order

    FROM {{ ref('stg_orders') }}
    GROUP BY customer_id
),

customer_rfm AS (
    SELECT
        customer_id,

        -- Raw metrics
        total_orders,
        total_items,
        total_quantity,
        total_revenue,
        avg_order_value,
        avg_items_per_order,
        first_order_date,
        last_order_date,
        days_as_customer,
        days_since_last_order,

        -- Recency score (1-5, higher is better)
        CASE
            WHEN days_since_last_order <= 30 THEN 5
            WHEN days_since_last_order <= 60 THEN 4
            WHEN days_since_last_order <= 90 THEN 3
            WHEN days_since_last_order <= 180 THEN 2
            ELSE 1
        END AS recency_score,

        -- Frequency score (1-5, based on order count)
        CASE
            WHEN total_orders >= 20 THEN 5
            WHEN total_orders >= 10 THEN 4
            WHEN total_orders >= 5 THEN 3
            WHEN total_orders >= 2 THEN 2
            ELSE 1
        END AS frequency_score,

        -- Monetary score (1-5, based on revenue)
        CASE
            WHEN total_revenue >= {{ var('vip_threshold') }} THEN 5
            WHEN total_revenue >= {{ var('high_value_threshold') }} THEN 4
            WHEN total_revenue >= 1000 THEN 3
            WHEN total_revenue >= 100 THEN 2
            ELSE 1
        END AS monetary_score,

        -- Overall RFM score
        NULLIF(
            (CASE
                WHEN days_since_last_order <= 30 THEN 5
                WHEN days_since_last_order <= 60 THEN 4
                WHEN days_since_last_order <= 90 THEN 3
                WHEN days_since_last_order <= 180 THEN 2
                ELSE 1
            END +
            CASE
                WHEN total_orders >= 20 THEN 5
                WHEN total_orders >= 10 THEN 4
                WHEN total_orders >= 5 THEN 3
                WHEN total_orders >= 2 THEN 2
                ELSE 1
            END +
            CASE
                WHEN total_revenue >= {{ var('vip_threshold') }} THEN 5
                WHEN total_revenue >= {{ var('high_value_threshold') }} THEN 4
                WHEN total_revenue >= 1000 THEN 3
                WHEN total_revenue >= 100 THEN 2
                ELSE 1
            END), 0
        ) AS rfm_score

    FROM customer_orders
),

segment_assignments AS (
    SELECT
        customer_id,
        total_orders,
        total_revenue,
        avg_order_value,
        first_order_date,
        last_order_date,
        days_as_customer,
        days_since_last_order,
        recency_score,
        frequency_score,
        monetary_score,
        rfm_score,

        -- Customer segment based on RFM
        CASE
            WHEN rfm_score >= 13 THEN 'Champions'
            WHEN rfm_score >= 10 AND recency_score >= 4 THEN 'Loyal Customers'
            WHEN rfm_score >= 10 AND frequency_score >= 4 THEN 'Potential Loyalists'
            WHEN monetary_score >= 4 AND recency_score <= 2 THEN 'At Risk'
            WHEN recency_score = 1 AND frequency_score >= 3 THEN 'Hibernating'
            WHEN recency_score >= 4 AND frequency_score <= 2 THEN 'Recent Customers'
            WHEN recency_score >= 3 AND frequency_score <= 2 THEN 'Potential Customers'
            WHEN recency_score <= 2 AND frequency_score <= 2 THEN 'Lost'
            ELSE 'Other'
        END AS customer_segment,

        -- Tier assignment
        CASE
            WHEN total_revenue >= {{ var('vip_threshold') }} THEN 'VIP'
            WHEN total_revenue >= {{ var('high_value_threshold') }} THEN 'Gold'
            WHEN total_revenue >= 1000 THEN 'Silver'
            ELSE 'Bronze'
        END AS customer_tier

    FROM customer_rfm
)

SELECT *
FROM segment_assignments
