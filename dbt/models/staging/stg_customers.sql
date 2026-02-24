-- stg_customers.sql

{{ config(materialized='view') }}

SELECT
    customer_id,
    first_name,
    last_name,
    CONCAT(first_name, ' ', last_name)                         AS full_name,
    CONCAT(LEFT(email, 3), '***@', REGEXP_EXTRACT(email, '@(.+)$', 1)) AS email_masked,
    REGEXP_EXTRACT(email, '@(.+)$', 1)                         AS email_domain,
    UPPER(TRIM(country))   AS country,
    INITCAP(TRIM(segment)) AS segment,
    TO_DATE(signup_date, 'yyyy-MM-dd') AS signup_date
FROM {{ source('bronze', 'customers') }}
WHERE customer_id IS NOT NULL
  AND email       IS NOT NULL
