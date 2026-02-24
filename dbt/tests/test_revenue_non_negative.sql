-- Custom test: net_revenue must always be >= 0
SELECT *
FROM {{ ref('mart_revenue_daily') }}
WHERE net_revenue < 0
