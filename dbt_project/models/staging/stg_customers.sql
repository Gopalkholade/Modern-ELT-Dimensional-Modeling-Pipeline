{{ config(materialized='view') }}

with source as (
    select *
    from {{ source('raw_ecommerce', 'raw_customers') }}
)

select
    customer_id,
    email,
    loyalty_tier,
    region,
    updated_at
from source
