{% snapshot snap_customers %}
{{
    config(
        target_database=target.database,
        target_schema=target.schema if target.name == 'ci' else 'MARTS',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

    select
        customer_id,
        customer_email,
        loyalty_tier,
        region,
        updated_at
    from {{ ref('stg_customers') }}

{% endsnapshot %}
