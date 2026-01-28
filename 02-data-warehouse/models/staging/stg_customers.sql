{{
    config(
        materialized='view',
        tags=['staging', 'daily']
    )
}}

/**
  Customers staging model

  This model cleanses and standardizes customer data.
  Derives additional fields for segmentation.

  Transformations:
  - Standardizes email addresses
  - Categorizes customers by country/region
  - Adds geographic grouping
  - Flags customer status

  Source: raw.customers
  Destination: stg_customers
*/

WITH customers AS (
    SELECT
        -- Primary key
        customer_id,

        -- Name fields
        TRIM(customer_name) AS customer_name,
        SPLIT_PART(customer_name, ' ', 1) AS first_name,
        SPLIT_PART(customer_name, ' ', ARRAY_LENGTH(REGEXP_SPLIT_TO_ARRAY(customer_name, '\s+'), 1)) AS last_name,

        -- Contact info
        LOWER(TRIM(email)) AS email,
        TRIM(phone) AS phone,

        -- Location
        UPPER(TRIM(country)) AS country,
        INITCAP(TRIM(city)) AS city,

        -- Region mapping
        CASE
            WHEN UPPER(TRIM(country)) IN ('US', 'USA', 'UNITED STATES') THEN 'North America'
            WHEN UPPER(TRIM(country)) IN ('CA', 'CAN', 'CANADA') THEN 'North America'
            WHEN UPPER(TRIM(country)) IN ('MX', 'MEX', 'MEXICO') THEN 'North America'
            WHEN UPPER(TRIM(country)) IN ('GB', 'UK', 'UNITED KINGDOM') THEN 'Europe'
            WHEN UPPER(TRIM(country)) IN ('FR', 'FRA', 'FRANCE') THEN 'Europe'
            WHEN UPPER(TRIM(country)) IN ('DE', 'GER', 'GERMANY') THEN 'Europe'
            WHEN UPPER(TRIM(country)) IN ('JP', 'JPN', 'JAPAN') THEN 'Asia'
            WHEN UPPER(TRIM(country)) IN ('CN', 'CHN', 'CHINA') THEN 'Asia'
            WHEN UPPER(TRIM(country)) IN ('AU', 'AUS', 'AUSTRALIA') THEN 'Oceania'
            ELSE 'Other'
        END AS region,

        -- Status (if available)
        CASE
            WHEN is_active = TRUE THEN 'Active'
            ELSE 'Inactive'
        END AS customer_status,

        -- Dates
        created_at,
        updated_at,

        -- Current record flag (for SCD)
        COALESCE(is_current, TRUE) AS is_current

    FROM {{ source('raw', 'customers') }}

    -- Remove duplicates, keep most recent
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY updated_at DESC
    ) = 1
)

SELECT *
FROM customers
