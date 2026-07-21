select
    product_name ,
    sum(quantity) as total_units_sold ,
    sum(amount) as total_revenue
from {{ ref('stg_orders')}}
    group by product_name