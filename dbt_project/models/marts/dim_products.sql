select
    {{ dbt_utils.generate_surrogate_key(['product_id']) }} as product_sk,
    product_id,
    product_name,
    category,
    unit_price,
    is_active,
    updated_at
from {{ ref('stg_products') }}
