with source as (
    select *
    from {{ source('raw_ecommerce', 'raw_products') }}
)

select
    cast(trim(product_id) as varchar) as product_id,
    cast(trim(product_name) as varchar) as product_name,
    cast(upper(trim(category)) as varchar) as category,
    cast(unit_price as number(12, 2)) as unit_price,
    cast(is_active as boolean) as is_active,
    convert_timezone('UTC', cast(updated_at as timestamp_tz)) as updated_at,
    convert_timezone('UTC', cast(_loaded_at as timestamp_tz)) as _loaded_at
from source
