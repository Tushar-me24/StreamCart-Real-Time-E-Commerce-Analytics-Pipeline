select 
    city ,
    DATE(payment_date) as order_date ,
    sum(amount) as total_revenue ,
    count(*) as order_count
    from {{ ref('stg_orders') }}
    group by city  , DATE(payment_date)