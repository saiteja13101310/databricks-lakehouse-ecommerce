-- stg_products.sql

{{ config(materialized='view') }}

SELECT
    product_id,
    product_name,
    INITCAP(TRIM(category))    AS category,
    INITCAP(TRIM(subcategory)) AS subcategory,
    INITCAP(TRIM(brand))       AS brand,
    CAST(cost_price  AS DOUBLE) AS cost_price,
    CAST(list_price  AS DOUBLE) AS list_price,
    ROUND((list_price - cost_price) / list_price * 100, 2) AS margin_pct,
    CASE
        WHEN list_price >= 500 THEN 'Premium'
        WHEN list_price >= 100 THEN 'Mid-Range'
        ELSE 'Budget'
    END AS price_tier
FROM {{ source('bronze', 'products') }}
WHERE product_id IS NOT NULL
  AND list_price  > 0
