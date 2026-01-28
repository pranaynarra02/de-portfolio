-- Data quality tests for the data warehouse

-- Test 1: Verify total revenue matches across models
{{
    config(
        tags=['data-quality', 'reconciliation']
    )
}}

WITH stg_revenue AS (
    SELECT SUM(revenue) AS total_revenue
    FROM {{ ref('stg_orders') }}
),
fct_revenue AS (
    SELECT SUM(gross_revenue) AS total_revenue
    FROM {{ ref('fct_orders') }}
),
summary_revenue AS (
    SELECT SUM(gross_revenue) AS total_revenue
    FROM {{ ref('fct_revenue_summary') }}
)
SELECT
    (SELECT total_revenue FROM stg_revenue) AS stg_orders_revenue,
    (SELECT total_revenue FROM fct_revenue) AS fct_orders_revenue,
    (SELECT total_revenue FROM summary_revenue) AS fct_revenue_summary_revenue,
    CASE
        WHEN ABS((SELECT total_revenue FROM stg_revenue) -
                  (SELECT total_revenue FROM fct_revenue)) < 0.01
        THEN 1
        ELSE 0
    END AS revenue_matches_stg_to_fct,
    CASE
        WHEN ABS((SELECT total_revenue FROM fct_revenue) -
                  (SELECT total_revenue FROM summary_revenue)) < 0.01
        THEN 1
        ELSE 0
    END AS revenue_matches_fct_to_summary
