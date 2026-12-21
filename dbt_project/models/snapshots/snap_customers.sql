{% snapshot snap_customers %}
{{
    config(
      target_database='ANALYTICS',
      target_schema='MARTS',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at'
    )
}}
select customer_id, email, loyalty_tier, region, updated_at
from {{ source('raw_ecommerce', 'raw_customers') }}
{% endsnapshot %}
