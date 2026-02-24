-- Custom test: every customer must have a valid LTV tier
SELECT *
FROM {{ ref('mart_customer_ltv') }}
WHERE ltv_tier NOT IN ('Platinum', 'Gold', 'Silver', 'Bronze')
