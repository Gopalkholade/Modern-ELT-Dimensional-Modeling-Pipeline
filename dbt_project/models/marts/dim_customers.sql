{{ config(materialized='table') }}

select
    md5(concat(customer_id, '|', dbt_valid_from)) as customer_sk,
    customer_id,
    email as customer_email,
    loyalty_tier,
    region,
    dbt_valid_from as effective_start_date,
    coalesce(dbt_valid_to, to_timestamp_tz('9999-12-31 23:59:59')) as effective_end_date,
    case when dbt_valid_to is null then true else false end as is_current
from {{ ref('snap_customers') }}
