{{
    config(
        materialized='view',
        tags=['staging', 'daily']
    )
}}

/**
  Products staging model

  This model cleanses and enriches product data.
  Calculates profit margins and categorizes products.

  Transformations:
  - Standardizes category names
  - Calculates profit margin
  - Adds pricing tiers
  - Flags premium/discount products

  Source: raw.products
  Destination: stg_products
*/

WITH products AS (
    SELECT
        -- Primary key
        product_id,

        -- Product details
        TRIM(product_name) AS product_name,
        INITCAP(TRIM(product_category)) AS product_category,
        INITCAP(TRIM(product_subcategory)) AS product_subcategory,
        TRIM(brand) AS brand,

        -- Pricing
        unit_price,
        cost,
        unit_price - cost AS profit,

        -- Calculated margin
        CASE
            WHEN unit_price > 0
            THEN (unit_price - cost) / unit_price * 100
            ELSE NULL
        END AS profit_margin_pct,

        -- Product attributes
        weight,
        size,
        TRIM(color) AS color,

        -- Status
        COALESCE(is_active, TRUE) AS is_active,

        -- Dates
        created_at,
        updated_at

    FROM {{ source('raw', 'products') }}
    WHERE product_id IS NOT NULL
),

enriched AS (
    SELECT
        product_id,
        product_name,
        product_category,
        product_subcategory,
        brand,
        unit_price,
        cost,
        profit,
        profit_margin_pct,
        weight,
        size,
        color,
        is_active,
        created_at,
        updated_at,

        -- Pricing tier classification
        CASE
            WHEN unit_price < 25 THEN 'Budget'
            WHEN unit_price < 100 THEN 'Standard'
            WHEN unit_price < 250 THEN 'Premium'
            ELSE 'Luxury'
        END AS price_tier,

        -- Profitability classification
        CASE
            WHEN profit_margin_pct >= 50 THEN 'High Margin'
            WHEN profit_margin_pct >= 30 THEN 'Medium Margin'
            WHEN profit_margin_pct >= 10 THEN 'Low Margin'
            WHEN profit_margin_pct < 10 THEN 'Low Margin'
            ELSE 'Unknown'
        END AS margin_category,

        -- Product tier
        CASE
            WHEN profit_margin_pct >= 50 AND unit_price >= 100 THEN 'Tier 1 - Star'
            WHEN profit_margin_pct >= 30 AND unit_price >= 50 THEN 'Tier 2 - Core'
            WHEN profit_margin_pct >= 10 THEN 'Tier 3 - Standard'
            ELSE 'Tier 4 - Review'
        END AS product_tier

    FROM products
)

SELECT *
FROM enriched
WHERE profit_margin_pct IS NOT NULL  -- Remove invalid pricing
   OR cost IS NULL  -- Keep products without cost data
