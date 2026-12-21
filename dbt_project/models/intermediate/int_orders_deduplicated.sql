{{ config(materialized='ephemeral') }}

with deduped as (
    select
        *,
        row_number() over (
            partition by order_id
            order by updated_at desc
        ) as rn
    from {{ ref('stg_orders') }}
    where cdc_action = 'INSERT'
)

select
    order_id,
    customer_id,
    status,
    order_total,
    to_varchar(date_trunc('day', updated_at), 'YYYY-MM-DD') as date_id,
    updated_at
from deduped
where rn = 1
