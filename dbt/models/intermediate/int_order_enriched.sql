-- int_order_enriched.sql
-- Joins orders + customers + products for enriched analytical layer

{{ config(
    materialized='table',
    file_format='delta',
    partition_by=['order_year', 'order_month'],
    post_hook="OPTIMIZE {{ this }} ZORDER BY (customer_id, category)"
) }}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
products AS (
    SELECT * FROM {{ ref('stg_products') }}
)

SELECT
    o.order_id,
    o.order_date,
    o.order_year,
    o.order_month,
    o.customer_id,
    c.full_name          AS customer_name,
    c.country,
    c.segment            AS customer_segment,
    c.email_domain,
    o.product_id,
    p.product_name,
    p.category,
    p.subcategory,
    p.brand,
    p.price_tier,
    p.margin_pct,
    o.quantity,
    o.unit_price,
    o.line_total,
    o.order_status,
    o.shipping_state,
    o.shipping_city,
    o.payment_method,
    CASE WHEN o.order_status = 'COMPLETED' THEN TRUE ELSE FALSE END AS is_completed,
    CASE WHEN o.order_status = 'CANCELLED' THEN TRUE ELSE FALSE END AS is_cancelled,
    CURRENT_TIMESTAMP() AS _dbt_updated_at

FROM orders o
LEFT JOIN customers c ON o.customer_id = c.customer_id
LEFT JOIN products  p ON o.product_id  = p.product_id
