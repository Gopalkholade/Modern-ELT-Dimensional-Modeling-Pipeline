{{ config(materialized='view') }}

with source as (
    select *
    from {{ source('raw_ecommerce', 'raw_orders') }}
)

select
    order_id,
    customer_id,
    status,
    order_total,
    cdc_action,
    updated_at
from source
