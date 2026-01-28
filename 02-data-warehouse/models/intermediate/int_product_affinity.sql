{{
    config(
        materialized='table',
        tags=['intermediate', 'weekly']
    )
}}

/**
  Product affinity intermediate model

  Identifies products frequently purchased together.
  Uses market basket analysis for recommendations.

  Metrics:
  - Product pair co-occurrence
  - Lift ratio (products bought together vs random)
  - Confidence score
  - Support count

  Used by: Product recommendation engine
*/

WITH order_products AS (
    SELECT
        order_id,
        product_id,
        customer_id,
        order_date,
        revenue
    FROM {{ ref('stg_orders') }}
),

product_pairs AS (
    SELECT
        o1.product_id AS product_1,
        o2.product_id AS product_2,
        o1.order_id,
        COUNT(*) AS co_occurrence_count
    FROM order_products o1
    INNER JOIN order_products o2
        ON o1.order_id = o2.order_id
        AND o1.product_id < o2.product_id  -- Avoid duplicates
    GROUP BY o1.product_id, o2.product_id, o1.order_id
),

pair_metrics AS (
    SELECT
        product_1,
        product_2,
        COUNT(DISTINCT order_id) AS orders_together,
        COUNT(DISTINCT order_id) / (
            SELECT COUNT(DISTINCT order_id) FROM order_products
        )::DECIMAL(10, 4) AS support
    FROM product_pairs
    GROUP BY product_1, product_2
),

product_counts AS (
    SELECT
        product_id,
        COUNT(DISTINCT order_id) AS total_product_orders,
        COUNT(DISTINCT order_id)::DECIMAL / (
            SELECT COUNT(DISTINCT order_id) FROM order_products
        )::DECIMAL(10, 4) AS product_support
    FROM order_products
    GROUP BY product_id
),

affinity_metrics AS (
    SELECT
        p.product_1,
        p.product_2,
        p.orders_together,
        p.support,

        -- Confidence: % of product_1 orders that include product_2
        p.orders_together / NULLIF(pc1.total_product_orders, 0) AS confidence_1_to_2,
        p.orders_together / NULLIF(pc2.total_product_orders, 0) AS confidence_2_to_1,

        -- Lift: How much more likely products are bought together vs random
        p.support / NULLIF(pc1.product_support * pc2.product_support, 0) AS lift,

        -- Combined confidence score
        (p.orders_together / NULLIF(pc1.total_product_orders, 0) +
         p.orders_together / NULLIF(pc2.total_product_orders, 0)) / 2 AS avg_confidence

    FROM pair_metrics p
    INNER JOIN product_counts pc1 ON p.product_1 = pc1.product_id
    INNER JOIN product_counts pc2 ON p.product_2 = pc2.product_id
),

ranked AS (
    SELECT
        product_1,
        product_2,
        orders_together,
        support,
        confidence_1_to_2,
        confidence_2_to_1,
        avg_confidence,
        lift,

        -- Ranking for each product
        ROW_NUMBER() OVER (PARTITION BY product_1 ORDER BY lift DESC) AS rank_for_product_1,
        ROW_NUMBER() OVER (PARTITION BY product_2 ORDER BY lift DESC) AS rank_for_product_2,

        -- Affinity strength classification
        CASE
            WHEN lift >= 3 THEN 'Strong'
            WHEN lift >= 2 THEN 'Moderate'
            WHEN lift >= 1.2 THEN 'Weak'
            ELSE 'None'
        END AS affinity_strength

    FROM affinity_metrics
    WHERE orders_together >= 5  -- Minimum threshold
)

SELECT *
FROM ranked
WHERE lift > 1  -- Only show positive correlations
   AND rank_for_product_1 <= 10  -- Top 10 pairs per product
