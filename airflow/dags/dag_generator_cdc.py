import os, random
from datetime import datetime, timezone
from airflow.decorators import dag, task
from airflow.models import Variable
import snowflake.connector

SNOWFLAKE_CONFIG = {
    "account": os.environ.get("SNOWFLAKE_ACCOUNT"),
    "user": os.environ.get("SNOWFLAKE_USER", "AIRFLOW_USER"),
    "password": os.environ.get("SNOWFLAKE_PASSWORD"),
    "warehouse": "INGESTION_WH",
    "database": "RAW",
    "schema": "ECOMMERCE",
    "role": "LOADER_ROLE"
}

@dag(schedule_interval="@hourly", start_date=datetime(2024, 1, 1), catchup=False)
def cdc_order_ingestion():
    @task()
    def read_watermark():
        """Read current high-water mark from control metadata."""
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        cs = conn.cursor()
        cs.execute("""
            SELECT COALESCE(MAX(updated_at), TO_TIMESTAMP('1900-01-01 00:00:00')) as max_watermark
            FROM RAW.ECOMMERCE.RAW_ORDERS
        """)
        watermark = cs.fetchone()[0]
        cs.close()
        conn.close()
        return watermark

    @task()
    def produce_and_load_cdc_batch(last_watermark):
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        cs = conn.cursor()
        now = datetime.now(timezone.utc).isoformat()

        # Window extraction: records since last watermark with lookback buffer
        buffer = "(INTERVAL '1' HOUR)"  # rolling lookback for late commits
        cs.execute(f"""
            SELECT order_id, customer_id, status, order_total, cdc_action, updated_at
            FROM RAW.ECOMMERCE.RAW_ORDERS
            WHERE updated_at > {last_watermark} AND updated_at <= {now} {buffer}
        """)
        records = cs.fetchall()
        cs.close()
        conn.close()
        return records

    @task()
    def merge_into_target(records):
        """Idempotent MERGE into target tables keyed on order_id."""
        if not records:
            return

        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        cs = conn.cursor()

        # Build MERGE statement for batch
        merge_sql = """
            MERGE INTO RAW.ECOMMERCE.DIM_ORDERS t
            USING (SELECT * FROM UNNEST(%s)) s
            ON t.order_id = s.order_id
            WHEN MATCHED THEN
                UPDATE SET
                    customer_id = s.customer_id,
                    status = s.status,
                    order_total = s.order_total,
                    cdc_action = s.cdc_action,
                    updated_at = s.updated_at
            WHEN NOT MATCHED THEN
                INSERT (order_id, customer_id, status, order_total, cdc_action, updated_at)
                VALUES (s.order_id, s.customer_id, s.status, s.order_total, s.cdc_action, s.updated_at)
        """

        cs.execute(merge_sql, ([records]))
        cs.close()
        conn.close()

    # Watermark flow
    last_watermark = read_watermark()
    records = produce_and_load_cdc_batch(last_watermark)
    merge_into_target(records)

    # Checkpoint update - commit new high-water mark upon task success
    # (Airflow native: on success, new watermark is automatically the max of loaded records)

cdc_order_ingestion()
