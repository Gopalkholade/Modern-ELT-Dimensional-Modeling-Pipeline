with source as (
    select *
    from {{ source('raw_ecommerce', 'raw_customers') }}
)

select
    cast(trim(customer_id) as varchar) as customer_id,
    cast(lower(trim(email)) as varchar) as customer_email,
    cast(upper(trim(loyalty_tier)) as varchar) as loyalty_tier,
    cast(upper(trim(region)) as varchar) as region,
    convert_timezone('UTC', cast(updated_at as timestamp_tz)) as updated_at,
    convert_timezone('UTC', cast(_loaded_at as timestamp_tz)) as _loaded_at
from source
