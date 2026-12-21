{{ config(
    severity = 'error'
) }}

with validation as (
    select *
    from {{ ref('fct_orders') }}
    where total_order_value < 0
)

select *
from validation
where total_order_value is not null
