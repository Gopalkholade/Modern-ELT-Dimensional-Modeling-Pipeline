# dbt Project — Modern ELT Pipeline

Kimball dimensional modeling project built with **dbt Core** targeting **Snowflake**:

- `models/staging/` — Standardized views with enforced schema contracts (`stg_orders`, `stg_customers`, `stg_products`)
- `models/intermediate/` — Ephemeral CDC deduplication (`int_orders_deduplicated`)
- `snapshots/` — SCD Type 2 customer history (`snap_customers`)
- `models/marts/` — Conformed star-schema facts & dimensions (`fct_orders`, `dim_customers`, `dim_products`, `dim_date`)
- `tests/` — Custom singular data-quality tests (`assert_order_totals_non_negative`)
- `macros/` — Schema routing (`generate_schema_name`) and ephemeral CI schema lifecycle (`ci_schema`)

## Run Locally

```bash
dbt deps
dbt build
```
