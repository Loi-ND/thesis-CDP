import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta
import argparse 
import os

from minio import Minio
from io import BytesIO

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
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
    help="Start date for data extraction (YYYY-MM-DD)"
    )

args = parser.parse_args()

ingest_date = args.ingest_date
process_date = (
    datetime.strptime(
        ingest_date,
        f"%Y-%m-%d"
    ).date()
    + timedelta(days=1)
).strftime(f"%Y-%m-%d")

# 1. PostgreSQL connection
conn = psycopg2.connect(
    host="postgres",
    port=5432,
    database="project",
    user="postgres",
    password="postgres"
)

# 2. Extract data
df = pd.read_sql(
    f"SELECT * FROM pos.customers WHERE join_date < '{process_date}'",
    conn
)

conn.close()


# 3. Convert to Parquet in memory
table = pa.Table.from_pandas(df, preserve_index=False)

buffer = BytesIO()

pq.write_table(
    table,
    buffer,
    compression="snappy"
)

buffer.seek(0)


# 4. MinIO connection
client = Minio(
    "minio:9000",
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)


# 5. Upload Parquet
client.put_object(
    bucket_name="bronze",
    object_name=f"pos/customers/year={ingest_date[:4]}/month={ingest_date[5:7]}/day={ingest_date[8:10]}/data.parquet",
    data=buffer,
    length=buffer.getbuffer().nbytes,
    content_type="application/octet-stream"
)

print("Upload completed!")