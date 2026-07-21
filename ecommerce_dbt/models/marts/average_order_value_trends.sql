SELECT 
    payment_date::DATE AS order_date,
    round(AVG(amount), 2) AS average_order_value,
    COUNT(order_id) AS order_count
FROM {{ ref('stg_orders') }}
GROUP BY payment_date::DATE