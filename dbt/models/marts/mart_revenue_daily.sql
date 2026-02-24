-- mart_revenue_daily.sql
-- Business-facing daily revenue mart for Power BI / Tableau

{{ config(
    materialized='table',
    file_format='delta',
    partition_by=['order_year']
) }}

SELECT
    order_date,
    order_year,
    order_month,
    category,
    country,
    customer_segment,
    COUNT(order_id)                                          AS total_orders,
    COUNT(DISTINCT customer_id)                              AS unique_customers,
    SUM(line_total)                                          AS gross_revenue,
    SUM(CASE WHEN is_completed THEN line_total ELSE 0 END)  AS net_revenue,
    SUM(CASE WHEN is_cancelled THEN line_total ELSE 0 END)  AS cancelled_revenue,
    AVG(line_total)                                          AS avg_order_value,
    SUM(quantity)                                            AS total_units_sold,
    AVG(margin_pct)                                          AS avg_margin_pct,
    ROUND(SUM(CASE WHEN is_completed THEN line_total ELSE 0 END) /
          NULLIF(SUM(line_total), 0) * 100, 1)              AS completion_rate_pct,
    CURRENT_TIMESTAMP()                                      AS _dbt_updated_at

FROM {{ ref('int_order_enriched') }}
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY order_date
