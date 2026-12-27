import json
import logging
import os
import random
import urllib.request
from contextlib import closing
from datetime import datetime, timedelta, timezone

import snowflake.connector
from airflow.decorators import dag, task

PIPELINE_NAME = "cdc_order_ingestion"
LOOKBACK_HOURS = 1
DEFAULT_WATERMARK = "2024-01-01T00:00:00+00:00"

SAMPLE_TIERS = ["BRONZE", "SILVER", "GOLD", "PLATINUM"]
SAMPLE_REGIONS = ["NORTH", "SOUTH", "EAST", "WEST"]
SAMPLE_STATUSES = ["PENDING", "SHIPPED", "DELIVERED", "CANCELLED"]
SAMPLE_PRODUCTS = [
    ("PROD-101", "Wireless Headphones", "ELECTRONICS", 149.99),
    ("PROD-102", "Mechanical Keyboard", "ELECTRONICS", 119.50),
    ("PROD-103", "Ergonomic Chair", "FURNITURE", 399.00),
    ("PROD-104", "Standing Desk", "FURNITURE", 549.00),
    ("PROD-105", "Insulated Water Bottle", "ACCESSORIES", 34.95),
]


def _get_snowflake_connection():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ.get("SNOWFLAKE_USER", "AIRFLOW_USER"),
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "INGESTION_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "RAW"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "ECOMMERCE"),
        role=os.environ.get("SNOWFLAKE_ROLE", "LOADER_ROLE"),
    )


def _send_failure_alert(context):
    """Send an optional webhook alert when a task fails."""
    webhook_url = os.environ.get("ALERT_WEBHOOK_URL")
    if not webhook_url:
        logging.warning(
            "Task %s failed in DAG %s (ALERT_WEBHOOK_URL not configured).",
            context.get("task_instance").task_id,
            context.get("dag").dag_id,
        )
        return

    payload = json.dumps(
        {
            "text": (
                f"Airflow failure in `{context['dag'].dag_id}`."
                f"`{context['task_instance'].task_id}` "
                f"(run_id={context['run_id']})"
            )
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10):
            pass
    except Exception as exc:  # pragma: no cover - best-effort alerting
        logging.error("Failed to deliver failure alert webhook: %s", exc)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": _send_failure_alert,
}


@dag(
    dag_id=PIPELINE_NAME,
    schedule="@hourly",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["elt", "cdc", "snowflake"],
)
def cdc_order_ingestion():
    @task()
    def read_watermark() -> str:
        """Read current high-water mark from RAW.ECOMMERCE.INGESTION_WATERMARKS."""
        with closing(_get_snowflake_connection()) as conn, closing(conn.cursor()) as cs:
            cs.execute(
                """
                SELECT last_watermark
                FROM RAW.ECOMMERCE.INGESTION_WATERMARKS
                WHERE pipeline_name = %s
                """,
                (PIPELINE_NAME,),
            )
            row = cs.fetchone()
        if row and row[0] is not None:
            return row[0].astimezone(timezone.utc).isoformat()
        return DEFAULT_WATERMARK

    @task()
    def stage_cdc_batch(last_watermark_iso: str) -> dict:
        """Generate synthetic CDC deltas and load master + staging tables."""
        now = datetime.now(timezone.utc)
        last_wm = datetime.fromisoformat(last_watermark_iso)
        window_start = last_wm - timedelta(hours=LOOKBACK_HOURS)

        # Keep customer timestamps slightly ahead of order timestamps so SCD2
        # point-in-time joins always resolve for newly created customers.
        customer_ts = (now - timedelta(seconds=5)).isoformat()
        order_ts = now.isoformat()
        loaded_ts = now.isoformat()

        customer_ids = [f"CUST-{i}" for i in range(100, 130)]
        customers = [
            (
                cid,
                f"{cid.lower()}@example.com",
                random.choice(SAMPLE_TIERS),
                random.choice(SAMPLE_REGIONS),
                customer_ts,
                loaded_ts,
            )
            for cid in customer_ids
        ]

        products = [
            (pid, name, category, price, True, customer_ts, loaded_ts)
            for pid, name, category, price in SAMPLE_PRODUCTS
        ]

        orders = []
        for order_num in random.sample(range(1000, 1200), 50):
            order_id = f"ORD-{order_num}"
            cid = random.choice(customer_ids)
            pid, _, _, unit_price = random.choice(SAMPLE_PRODUCTS)
            qty = random.randint(1, 5)
            status = random.choice(SAMPLE_STATUSES)
            cdc_action = random.choices(
                ["INSERT", "UPDATE", "DELETE"], weights=[70, 25, 5], k=1
            )[0]
            orders.append(
                (
                    order_id,
                    cid,
                    pid,
                    status,
                    round(unit_price * qty, 2),
                    cdc_action,
                    order_ts,
                    loaded_ts,
                )
            )

        with closing(_get_snowflake_connection()) as conn, closing(conn.cursor()) as cs:
            # Upsert products master table
            cs.executemany(
                """
                MERGE INTO RAW.ECOMMERCE.RAW_PRODUCTS AS t
                USING (
                    SELECT
                        %s AS product_id,
                        %s AS product_name,
                        %s AS category,
                        %s AS unit_price,
                        %s AS is_active,
                        TO_TIMESTAMP_TZ(%s) AS updated_at,
                        TO_TIMESTAMP_TZ(%s) AS _loaded_at
                ) AS s
                ON t.product_id = s.product_id
                WHEN MATCHED AND s.updated_at >= t.updated_at THEN
                    UPDATE SET
                        product_name = s.product_name,
                        category = s.category,
                        unit_price = s.unit_price,
                        is_active = s.is_active,
                        updated_at = s.updated_at,
                        _loaded_at = s._loaded_at
                WHEN NOT MATCHED THEN
                    INSERT (product_id, product_name, category, unit_price, is_active, updated_at, _loaded_at)
                    VALUES (s.product_id, s.product_name, s.category, s.unit_price, s.is_active, s.updated_at, s._loaded_at)
                """,
                products,
            )

            # Upsert customers master table (current state; history tracked in snap_customers)
            cs.executemany(
                """
                MERGE INTO RAW.ECOMMERCE.RAW_CUSTOMERS AS t
                USING (
                    SELECT
                        %s AS customer_id,
                        %s AS email,
                        %s AS loyalty_tier,
                        %s AS region,
                        TO_TIMESTAMP_TZ(%s) AS updated_at,
                        TO_TIMESTAMP_TZ(%s) AS _loaded_at
                ) AS s
                ON t.customer_id = s.customer_id
                WHEN MATCHED AND s.updated_at >= t.updated_at THEN
                    UPDATE SET
                        email = s.email,
                        loyalty_tier = s.loyalty_tier,
                        region = s.region,
                        updated_at = s.updated_at,
                        _loaded_at = s._loaded_at
                WHEN NOT MATCHED THEN
                    INSERT (customer_id, email, loyalty_tier, region, updated_at, _loaded_at)
                    VALUES (s.customer_id, s.email, s.loyalty_tier, s.region, s.updated_at, s._loaded_at)
                """,
                customers,
            )

            # Replace transient staging batch with current window events
            cs.execute("TRUNCATE TABLE RAW.ECOMMERCE.STG_CDC_ORDERS")
            cs.executemany(
                """
                INSERT INTO RAW.ECOMMERCE.STG_CDC_ORDERS
                    (order_id, customer_id, product_id, status, order_total, cdc_action, updated_at, _loaded_at)
                VALUES
                    (%s, %s, %s, %s, %s, %s, TO_TIMESTAMP_TZ(%s), TO_TIMESTAMP_TZ(%s))
                """,
                orders,
            )

        return {
            "window_start": window_start.isoformat(),
            "window_end": order_ts,
            "staged_rows": len(orders),
        }

    @task()
    def merge_orders_into_raw(batch_meta: dict) -> dict:
        """Idempotently merge staged CDC events into RAW.ECOMMERCE.RAW_ORDERS."""
        with closing(_get_snowflake_connection()) as conn, closing(conn.cursor()) as cs:
            cs.execute(
                """
                MERGE INTO RAW.ECOMMERCE.RAW_ORDERS AS t
                USING (
                    SELECT
                        order_id,
                        customer_id,
                        product_id,
                        status,
                        order_total,
                        cdc_action,
                        updated_at,
                        _loaded_at
                    FROM RAW.ECOMMERCE.STG_CDC_ORDERS
                    WHERE updated_at > TO_TIMESTAMP_TZ(%s)
                      AND updated_at <= TO_TIMESTAMP_TZ(%s)
                ) AS s
                ON t.order_id = s.order_id
                   AND t.updated_at = s.updated_at
                   AND t.cdc_action = s.cdc_action
                WHEN NOT MATCHED THEN
                    INSERT (order_id, customer_id, product_id, status, order_total, cdc_action, updated_at, _loaded_at)
                    VALUES (s.order_id, s.customer_id, s.product_id, s.status, s.order_total, s.cdc_action, s.updated_at, s._loaded_at)
                """,
                (batch_meta["window_start"], batch_meta["window_end"]),
            )
            merged_rows = cs.rowcount or 0

        return {**batch_meta, "merged_rows": merged_rows}

    @task()
    def validate_batch_quality(batch_meta: dict) -> dict:
        """Check minimum row count and data freshness after loading RAW_ORDERS."""
        with closing(_get_snowflake_connection()) as conn, closing(conn.cursor()) as cs:
            cs.execute(
                """
                SELECT COUNT(*), MAX(updated_at)
                FROM RAW.ECOMMERCE.RAW_ORDERS
                WHERE updated_at <= TO_TIMESTAMP_TZ(%s)
                """,
                (batch_meta["window_end"],),
            )
            total_rows, max_updated_at = cs.fetchone()

        if total_rows == 0 or max_updated_at is None:
            raise ValueError("RAW.ECOMMERCE.RAW_ORDERS is empty after ingestion.")

        new_watermark = max_updated_at.astimezone(timezone.utc).isoformat()
        return {**batch_meta, "total_rows": total_rows, "new_watermark": new_watermark}

    @task()
    def commit_watermark(batch_meta: dict) -> None:
        """Persist the new high-water mark after quality checks succeed."""
        with closing(_get_snowflake_connection()) as conn, closing(conn.cursor()) as cs:
            cs.execute(
                """
                MERGE INTO RAW.ECOMMERCE.INGESTION_WATERMARKS AS t
                USING (
                    SELECT
                        %s AS pipeline_name,
                        TO_TIMESTAMP_TZ(%s) AS last_watermark,
                        %s AS rows_loaded,
                        CURRENT_TIMESTAMP() AS updated_at
                ) AS s
                ON t.pipeline_name = s.pipeline_name
                WHEN MATCHED THEN
                    UPDATE SET
                        last_watermark = GREATEST(t.last_watermark, s.last_watermark),
                        rows_loaded = s.rows_loaded,
                        updated_at = s.updated_at
                WHEN NOT MATCHED THEN
                    INSERT (pipeline_name, last_watermark, rows_loaded, updated_at)
                    VALUES (s.pipeline_name, s.last_watermark, s.rows_loaded, s.updated_at)
                """,
                (
                    PIPELINE_NAME,
                    batch_meta["new_watermark"],
                    batch_meta["merged_rows"],
                ),
            )

    last_watermark = read_watermark()
    staged_meta = stage_cdc_batch(last_watermark)
    merged_meta = merge_orders_into_raw(staged_meta)
    validated_meta = validate_batch_quality(merged_meta)
    commit_watermark(validated_meta)


cdc_order_ingestion()
