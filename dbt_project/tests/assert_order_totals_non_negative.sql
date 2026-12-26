{{ config(severity='error') }}

select
    order_sk,
    order_id,
    total_order_value
from {{ ref('fct_orders') }}
where total_order_value < 0
