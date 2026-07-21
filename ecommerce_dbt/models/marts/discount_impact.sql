SELECT 
    SUM(price * quantity) AS gross_revenue,
    SUM(amount) AS net_revenue,
    SUM((price * quantity) - amount) AS total_revenue_lost,
    (SUM((price * quantity) - amount) / SUM(price * quantity)) * 100 AS average_discount_percentage
FROM {{ ref('stg_orders') }}
