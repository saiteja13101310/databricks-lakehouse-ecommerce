-- mart_customer_ltv.sql
-- Customer Lifetime Value mart for CRM and retention analytics

{{ config(materialized='table', file_format='delta') }}

WITH base AS (
    SELECT
        customer_id,
        customer_name,
        country,
        customer_segment,
        email_domain,
        COUNT(order_id)                                         AS total_orders,
        SUM(CASE WHEN is_completed THEN line_total ELSE 0 END)  AS lifetime_value,
        AVG(CASE WHEN is_completed THEN line_total END)         AS avg_order_value,
        MIN(order_date)                                         AS first_order_date,
        MAX(order_date)                                         AS last_order_date,
        COUNT(DISTINCT category)                                AS categories_purchased,
        SUM(quantity)                                           AS total_units
    FROM {{ ref('int_order_enriched') }}
    GROUP BY 1, 2, 3, 4, 5
)

SELECT
    *,
    DATEDIFF(last_order_date, first_order_date) + 1 AS days_as_customer,
    ROUND(lifetime_value / NULLIF(total_orders, 0), 2) AS revenue_per_order,
    CASE
        WHEN lifetime_value >= 5000 THEN 'Platinum'
        WHEN lifetime_value >= 2000 THEN 'Gold'
        WHEN lifetime_value >= 500  THEN 'Silver'
        ELSE 'Bronze'
    END AS ltv_tier,
    CASE
        WHEN DATEDIFF(CURRENT_DATE(), last_order_date) > 90 THEN 'High'
        WHEN DATEDIFF(CURRENT_DATE(), last_order_date) > 45 THEN 'Medium'
        ELSE 'Low'
    END AS churn_risk,
    RANK() OVER (ORDER BY lifetime_value DESC) AS ltv_rank,
    CURRENT_TIMESTAMP() AS _dbt_updated_at
FROM base
