SELECT
    payment_method,
    SUM(quantity) AS total_units_sold,
    SUM(amount) AS total_revenue,
    COUNT(*) AS order_count
FROM {{ ref('stg_orders') }}
GROUP BY payment_method