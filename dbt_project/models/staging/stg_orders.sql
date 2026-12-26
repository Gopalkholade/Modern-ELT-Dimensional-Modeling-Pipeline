with source as (
    select *
    from {{ source('raw_ecommerce', 'raw_orders') }}
)

select
    cast(trim(order_id) as varchar) as order_id,
    cast(trim(customer_id) as varchar) as customer_id,
    cast(trim(product_id) as varchar) as product_id,
    cast(upper(trim(status)) as varchar) as status,
    cast(order_total as number(12, 2)) as order_total,
    cast(upper(trim(cdc_action)) as varchar) as cdc_action,
    convert_timezone('UTC', cast(updated_at as timestamp_tz)) as updated_at,
    convert_timezone('UTC', cast(_loaded_at as timestamp_tz)) as _loaded_at
from source
