{{
    config(
        materialized='view',
        tags=['staging', 'hourly']
    )
}}

/**
  Orders staging model

  This model cleanses raw order data and standardizes column names.
  It performs basic validation and type casting.

  Transformations:
  - Converts order_date to date type
  - Calculates revenue (quantity * unit_price * (1 - discount))
  - Removes records with null critical fields
  - Standardizes currency values

  Source: raw.orders
  Destination: stg_orders
*/

WITH orders AS (
    SELECT
        -- Primary key
        order_id,

        -- Foreign keys
        customer_id,
        product_id,

        -- Date fields (cast to date)
        TRY_CAST(order_date AS DATE) AS order_date,
        TRY_CAST(ship_date AS DATE) AS ship_date,

        -- Order details
        quantity,
        unit_price,

        -- Discount (handle nulls)
        COALESCE(discount, 0) AS discount,

        -- Store/location
        store_id,

        -- Metadata
        created_at,
        updated_at

    FROM {{ source('raw', 'orders') }}

    -- Remove records with null critical fields
    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND TRY_CAST(order_date AS DATE) IS NOT NULL
),

enriched AS (
    SELECT
        order_id,
        customer_id,
        product_id,
        order_date,
        ship_date,
        store_id,

        -- Validations
        quantity,
        unit_price,
        discount,

        -- Calculated fields
        quantity * unit_price * (1 - discount / 100) AS revenue,
        quantity * unit_price AS list_price,

        -- Business logic
        CASE
            WHEN ship_date IS NULL THEN 'Unshipped'
            WHEN ship_date <= order_date THEN 'Same Day'
            WHEN ship_date <= order_date + INTERVAL '1 day' THEN 'Next Day'
            WHEN ship_date <= order_date + INTERVAL '3 days' THEN 'Fast'
            ELSE 'Standard'
        END AS shipping_speed,

        -- Metadata
        created_at,
        updated_at,

        -- Data quality flag
        CASE
            WHEN quantity <= 0 THEN 'Invalid Quantity'
            WHEN unit_price < 0 THEN 'Invalid Price'
            WHEN discount < 0 OR discount > 100 THEN 'Invalid Discount'
            ELSE 'Valid'
        END AS quality_flag

    FROM orders
)

SELECT *
FROM enriched
WHERE quality_flag = 'Valid'
