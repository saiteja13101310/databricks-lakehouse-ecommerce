-- stg_orders.sql
-- Staging model: lightweight type casting on top of Bronze orders
-- Materialized as view for efficiency

{{ config(materialized='view') }}

SELECT
    order_id,
    customer_id,
    product_id,
    CAST(quantity    AS INT)    AS quantity,
    CAST(unit_price  AS DOUBLE) AS unit_price,
    ROUND(CAST(quantity AS INT) * CAST(unit_price AS DOUBLE), 2) AS line_total,
    UPPER(TRIM(order_status))   AS order_status,
    TO_DATE(order_date, 'yyyy-MM-dd')  AS order_date,
    YEAR(TO_DATE(order_date, 'yyyy-MM-dd')) AS order_year,
    MONTH(TO_DATE(order_date, 'yyyy-MM-dd')) AS order_month,
    UPPER(TRIM(shipping_state)) AS shipping_state,
    shipping_city,
    LOWER(TRIM(payment_method)) AS payment_method,
    _ingestion_ts,
    _batch_date
FROM {{ source('bronze', 'orders') }}
WHERE order_id     IS NOT NULL
  AND customer_id  IS NOT NULL
  AND unit_price   > 0
  AND quantity     > 0
