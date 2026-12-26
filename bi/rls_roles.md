# Row-Level Security (RLS) Roles

Configure the following roles in Power BI Desktop under **Modeling → Manage Roles**.
Because relationships from `DIM_CUSTOMERS` to `FCT_ORDERS` are single-directional 1:Many,
filters on `DIM_CUSTOMERS` propagate automatically to `FCT_ORDERS`.

| Role Name | Target Table | DAX Filter Expression | Purpose |
| :--- | :--- | :--- | :--- |
| `Regional_Manager_West` | `DIM_CUSTOMERS` | `[region] = "WEST"` | Restricts visibility to West region customers and orders. |
| `Regional_Manager_East` | `DIM_CUSTOMERS` | `[region] = "EAST"` | Restricts visibility to East region customers and orders. |
| `Customer_Self_Service` | `DIM_CUSTOMERS` | `[customer_email] = USERPRINCIPALNAME()` | Dynamic RLS restricting each signed-in user to their own records. |
| `Executive_All_Access` | *(none)* | *(no filter)* | Full star-schema visibility for executives and analytics leads. |

## Validation Steps
1. Select **Modeling → View as** in Power BI Desktop.
2. Enable `Regional_Manager_West` and confirm `FCT_ORDERS` metrics match West-region totals in Snowflake.
3. Enable `Customer_Self_Service` with a sample email (e.g., `cust-100@example.com`) and confirm only that customer's historical SCD2 rows and orders appear.
