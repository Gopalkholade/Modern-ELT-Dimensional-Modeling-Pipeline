# Modern ELT & Dimensional Modeling Pipeline

An enterprise-grade ELT pipeline demonstrating:
- **Apache Airflow** incremental CDC ingestion with watermarking, lookback buffers, retries, and quality checks
- **dbt Core** Kimball dimensional modeling (`staging` → `intermediate` → `snapshots` → `marts`) with SCD Type 2 history and enforced staging contracts
- **GitHub Actions CI/CD** data-quality gates (`sqlfluff`, ephemeral PR schemas, `dbt snapshot`, `dbt build`, and automated schema teardown)
- **Power BI** semantic layer documentation, DAX measure library (`_Measures`), and Row-Level Security (RLS) definitions

## Architecture

```text
[Synthetic CDC Generator / Relational Source]
                     │
                     ▼
        [Apache Airflow Ingestion DAG]  (Watermarking, Retries, Quality Checks)
                     │
                     ▼
        [Snowflake RAW.ECOMMERCE]       (RAW_ORDERS, RAW_CUSTOMERS, RAW_PRODUCTS)
                     │
                     ├─► dbt Staging      (Views, enforced schema contracts, UTC casting)
                     ├─► dbt Intermediate (Ephemeral, CDC deduplication incl. UPDATE/DELETE)
                     ├─► dbt Snapshots    (SCD Type 2 customer history)
                     └─► dbt Marts        (dim_customers, dim_products, dim_date, fct_orders)
                               │
                               ▼
                 [Power BI Semantic Layer]  (Star Schema + DAX + Dynamic RLS)
```

## Quick Start

1. **Snowflake Setup**: Execute [snowflake/setup.sql](snowflake/setup.sql) in a Snowflake worksheet using `ACCOUNTADMIN` / `SYSADMIN` + `SECURITYADMIN`.
2. **Airflow (Docker)**:
   - Copy `airflow/.env.example` to `airflow/.env` and fill in your Snowflake credentials.
   - Start services:
     ```bash
     cd airflow
     docker compose up -d
     ```
   - Open Airflow UI at `http://localhost:8080` and trigger `cdc_order_ingestion`.
3. **dbt Core**:
   - Export `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD` (and optional overrides).
   - Run from `dbt_project/` with `DBT_PROFILES_DIR=../.dbt`:
     ```bash
     cd dbt_project
     dbt deps
     dbt build
     ```
4. **CI/CD**: Configure GitHub Actions repository secrets (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`). Pull requests touching `dbt_project/**` run `.github/workflows/ci-dbt.yml`.
5. **Power BI**: Follow [bi/README.md](bi/README.md) to connect Power BI Desktop to `ANALYTICS.MARTS`, apply DAX measures from [bi/dax_measures.dax](bi/dax_measures.dax), and configure RLS roles from [bi/rls_roles.md](bi/rls_roles.md).

## Repository Structure

```text
modern-elt-pipeline/
├── .github/workflows/
│   └── ci-dbt.yml
├── .dbt/
│   └── profiles.yml               # Local template (gitignored)
├── .gitattributes                 # Git LFS tracking for *.pbix
├── airflow/
│   ├── .env.example
│   ├── dags/
│   │   └── dag_generator_cdc.py
│   └── docker-compose.yml
├── dbt_project/
│   ├── .sqlfluff
│   ├── dbt_project.yml
│   ├── packages.yml
│   ├── macros/
│   │   ├── ci_schema.sql
│   │   └── generate_schema_name.sql
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   ├── schema.yml
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_customers.sql
│   │   │   └── stg_products.sql
│   │   ├── intermediate/
│   │   │   ├── schema.yml
│   │   │   └── int_orders_deduplicated.sql
│   │   └── marts/
│   │       ├── schema.yml
│   │       ├── dim_customers.sql
│   │       ├── dim_products.sql
│   │       ├── dim_date.sql
│   │       └── fct_orders.sql
│   ├── snapshots/
│   │   └── snap_customers.sql
│   └── tests/
│       └── assert_order_totals_non_negative.sql
├── snowflake/
│   └── setup.sql
├── bi/
│   ├── README.md
│   ├── dax_measures.dax
│   ├── rls_roles.md
│   ├── pbix/
│   │   └── modern_retail_sales.pbix  # Power BI semantic model (Git LFS)
│   └── assets/
│       └── executive_overview.png    # Exported executive dashboard screenshot
└── README.md
```

## Milestones

- **M1 (Weeks 1–2):** Snowflake RBAC/DDL, Dockerized Airflow, incremental CDC ingestion DAG
- **M2 (Weeks 3–4):** dbt Core staging contracts, intermediate CDC deduplication, Kimball star-schema marts (`dim_customers`, `dim_products`, `dim_date`, `fct_orders`)
- **M3 (Week 5):** SCD Type 2 snapshots + GitHub Actions CI data-quality gates with ephemeral PR schemas
- **M4 (Week 6):** Power BI dashboard (`.pbix`, Git LFS), DAX `_Measures` library, 4 RLS roles, and exported PNG screenshot (`bi/assets/executive_overview.png`)

## Executive Overview Dashboard

![Modern Retail Sales — Executive Overview](bi/assets/executive_overview.png)
