with ranked_events as (
    select
        order_id,
        customer_id,
        product_id,
        status,
        order_total,
        cdc_action,
        updated_at,
        _loaded_at,
        row_number() over (
            partition by order_id
            order by updated_at desc, _loaded_at desc
        ) as rn
    from {{ ref('stg_orders') }}
)

select
    order_id,
    customer_id,
    product_id,
    status,
    order_total,
    cast(to_char(updated_at, 'YYYYMMDD') as integer) as order_date_key,
    to_varchar(date_trunc('day', updated_at), 'YYYY-MM-DD') as date_id,
    updated_at
from ranked_events
where
    rn = 1
    and cdc_action != 'DELETE'
