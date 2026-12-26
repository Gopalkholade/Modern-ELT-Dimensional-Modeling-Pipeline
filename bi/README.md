# Power BI Semantic Layer Setup Guide

This directory contains the DAX measure library, Row-Level Security (RLS) specification, and placeholder locations for the Power BI binary and exported screenshots.

## Artifacts to Commit (via Power BI Desktop)
- `bi/pbix/modern_retail_sales.pbix` *(tracked with Git LFS via `.gitattributes`)*
- `bi/assets/executive_overview.png` *(exported executive dashboard screenshot)*

## 1. Connect to Snowflake
1. Open **Power BI Desktop** → **Get Data** → **Snowflake**.
2. Server: `<SNOWFLAKE_ACCOUNT>.snowflakecomputing.com`
3. Warehouse: `TRANSFORM_WH`
4. Role (Advanced Options): `ANALYST_ROLE`
5. Load the following tables from `ANALYTICS.MARTS`:
   - `FCT_ORDERS`
   - `DIM_CUSTOMERS`
   - `DIM_PRODUCTS`
   - `DIM_DATE`

## 2. Configure Star-Schema Relationships
Under **Model View**, create **1:Many, single-directional** relationships filtering from dimensions into `FCT_ORDERS`:

| From (1) | To (*) | Cardinality | Cross-Filter Direction |
| :--- | :--- | :--- | :--- |
| `DIM_CUSTOMERS[customer_sk]` | `FCT_ORDERS[customer_sk]` | 1 : * | Single |
| `DIM_PRODUCTS[product_sk]` | `FCT_ORDERS[product_sk]` | 1 : * | Single |
| `DIM_DATE[date_key]` | `FCT_ORDERS[order_date_key]` | 1 : * | Single |

Mark `DIM_DATE` as the Date Table using `full_date`.

## 3. Add Centralized `_Measures` Table
1. **Home** → **Enter Data** → create a blank table named `_Measures`.
2. Add the measures defined in [dax_measures.dax](dax_measures.dax).
3. Hide the placeholder column and format currency/percentage measures appropriately.

## 4. Configure Row-Level Security (RLS)
Follow [rls_roles.md](rls_roles.md) under **Modeling** → **Manage Roles**.

## 5. Save & Export
1. Save the workbook to `bi/pbix/modern_retail_sales.pbix`.
2. Export the primary dashboard page to `bi/assets/executive_overview.png`.
