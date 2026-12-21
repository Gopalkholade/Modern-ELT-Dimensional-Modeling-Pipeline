# Modern ELT & Dimensional Modeling Pipeline

A comprehensive ELT pipeline demonstrating:
- Apache Airflow incremental CDC ingestion with watermarking
- dbt Core Kimball dimensional modeling (SCD Type 2)
- CI/CD data quality contracts via GitHub Actions
- Power BI semantic layer with Row-Level Security

## Quick Start

1. **Infrastructure**: Dockerized Airflow + Snowflake (or local DuckDB/Snowflake)
2. **Ingestion**: Airflow DAG loads CDC batches into RAW.ECOMMERCE
3. **Transformation**: dbt runs staging → intermediate → marts → snapshots
4. **CI**: GitHub Actions triggers on PR with sqlfluff lint + dbt build + tests
5. **BI**: Power BI connects to ANALYTICS.MARTS star schema

## Repository Structure

```
modern-elt-pipeline/
├ .github/workflows/ci-dbt.yml
├ airflow/
│   dags/dag_generator_cdc.py
│   docker-compose.yml
├ dbt_project/
│ models/
│   staging/sources.yml, stg_orders.sql, stg_customers.sql
│ intermediate/int_orders_deduplicated.sql
│ marts/dim_customers.sql, fct_orders.sql, schema.yml
│ snapshots/snap_customers.sql
│ tests/assert_order_totals_non_negative.sql
│ dbt_project.yml
├ bi/
│ pbix/modern_retail_sales.pbix
│ assets/executive_overview.png
└ README.md
```

## Milestones

- **M1 (Weeks 1–2):** Dockerized Airflow + Snowflake setup + CDC ingestion DAG
- **M2 (Weeks 3–4):** dbt Core staging, intermediate, and Kimball star-schema marts
- **M3 (Week 5):** SCD Type 2 snapshots + GitHub Actions CI data-quality contracts
- **M4 (Week 6):** Power BI dashboard (.pbix), DAX measures, RLS rules, exported PNG screenshots
```
