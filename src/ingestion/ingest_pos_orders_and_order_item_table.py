
import os
import argparse
from datetime import datetime, timedelta
from io import BytesIO

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import psycopg2

from minio import Minio


# ==========================================
# CONFIGURATION
# ==========================================

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

BUCKET_NAME = "bronze"


# ==========================================
# ARGUMENT VALIDATION
# ==========================================

def validate_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return value
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"Invalid date: '{value}'. Expected format: YYYY-MM-DD"
        )


parser = argparse.ArgumentParser()

parser.add_argument(
    "--ingest_date",
    type=validate_date,
    required=True,
    help="Ingestion date (YYYY-MM-DD)"
)

args = parser.parse_args()

ingest_date = datetime.strptime(
    args.ingest_date, "%Y-%m-%d"
).date()

# Extract data from the previous day
process_date = ingest_date + timedelta(days=1)

start_time = f"{ingest_date.isoformat()}T00:00:00Z"
end_time = f"{process_date.isoformat()}T00:00:00Z"

year = ingest_date.strftime("%Y")
month = ingest_date.strftime("%m")
day = ingest_date.strftime("%d")


# ==========================================
# POSTGRESQL CONNECTION
# ==========================================

conn = psycopg2.connect(
    host="postgres",
    port=5432,
    database="project",
    user="postgres",
    password="postgres"
)


try:

    # ==========================================
    # 1. EXTRACT ORDERS
    # ==========================================

    orders_query = """
        SELECT *
        FROM pos.orders
        WHERE update_at >= %s
          AND update_at < %s
    """

    df_orders = pd.read_sql_query(
        sql=orders_query,
        con=conn,
        params=(start_time, end_time)
    )

    print(f"Extracted orders: {len(df_orders)}")


    # ==========================================
    # 2. EXTRACT ORDER ITEMS
    # ==========================================

    order_items_query = """
        SELECT oi.*
        FROM pos.order_item oi
        INNER JOIN pos.orders o
            ON oi.order_id = o.order_id
        WHERE o.update_at >= %s
          AND o.update_at < %s
    """

    df_order_items = pd.read_sql_query(
        sql=order_items_query,
        con=conn,
        params=(start_time, end_time)
    )

    print(f"Extracted order items: {len(df_order_items)}")


finally:
    conn.close()


# ==========================================
# MINIO CONNECTION
# ==========================================

client = Minio(
    "minio:9000",
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)


# ==========================================
# PARQUET CONVERSION & UPLOAD
# ==========================================

def upload_parquet(df, object_name):

    table = pa.Table.from_pandas(
        df,
        preserve_index=False
    )

    buffer = BytesIO()

    pq.write_table(
        table,
        buffer,
        compression="snappy"
    )

    buffer.seek(0)

    client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=object_name,
        data=buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream"
    )

    print(
        f"Uploaded: {object_name} | "
        f"Rows: {len(df)} | "
        f"Size: {buffer.getbuffer().nbytes} bytes"
    )


# ==========================================
# UPLOAD ORDERS
# ==========================================

orders_path = (
    f"pos/orders/"
    f"year={year}/month={month}/day={day}/data.parquet"
)

upload_parquet(
    df_orders,
    orders_path
)


# ==========================================
# UPLOAD ORDER ITEMS
# ==========================================

order_items_path = (
    f"pos/order_item/"
    f"year={year}/month={month}/day={day}/data.parquet"
)

upload_parquet(
    df_order_items,
    order_items_path
)


print(
    f"Ingestion completed for {ingest_date}"
)
