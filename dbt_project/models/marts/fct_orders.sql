{{ config(materialized='table') }}

with order_aggregates as (
    select
        order_id,
        customer_id,
        sum(order_total) as total_order_value,
        count(*) as order_count,
        max(updated_at) as last_updated
    from {{ ref('int_orders_deduplicated') }}
    group by order_id, customer_id
)

select
    {{ dbt_utils.generate_surrogate_key(['order_id']) }} as order_sk,
    order_id,
    date_id,
    customer_sk,
    total_order_value,
    order_count,
    last_updated
from order_aggregates
join {{ ref('dim_customers') }} using (customer_sk)
join {{ ref('dim_date') }} using (date_id)
