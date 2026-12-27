with orders as (
    select
        order_id,
        customer_id,
        product_id,
        status,
        order_total,
        order_date_key,
        updated_at
    from {{ ref('int_orders_deduplicated') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['o.order_id']) }} as order_sk,
    o.order_id,
    c.customer_sk,
    p.product_sk,
    d.date_key as order_date_key,
    o.status,
    o.order_total as total_order_value,
    1 as order_count,
    o.updated_at as last_updated
from orders as o
left join {{ ref('dim_customers') }} as c
    on
        o.customer_id = c.customer_id
        and o.updated_at >= c.effective_start_date
        and o.updated_at < c.effective_end_date
left join {{ ref('dim_products') }} as p
    on o.product_id = p.product_id
left join {{ ref('dim_date') }} as d
    on o.order_date_key = d.date_key
