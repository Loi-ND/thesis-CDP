# gold_dim_date
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)
import os
import argparse
from pyspark.sql.functions import (
    col, date_format
)

# ==========================================
# FUNCTIONS
# ==========================================

def validate_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return value

    except ValueError:
        raise argparse.ArgumentTypeError(
            f"Invalid date: '{value}'. Expected format: YYYY-MM-DD"
        )

# ==================================================
# 1. CONFIGURATION
# ==================================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]


SILVER_BUCKET="silver"
GOLD_BUCKET = "gold"

STAGE_2_DIM_DATE_PREFIX = "stage_2/dim_date"
GOLD_DIM_DATE_PREFIX = "dim_date"

# ==========================================
# ARGUMENTS
# ==========================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--process_date",
    type=validate_date,
    required=True,
    help="Processing date: YYYY-MM-DD"
)

args = parser.parse_args()

process_date = datetime.strptime(
    args.process_date,
    f"%Y-%m-%d"
).date()

day = process_date.strftime("%d")
month = process_date.strftime("%m")
year = process_date.strftime("%Y")

stg_2_dim_date_schema = StructType([
    StructField("date", StringType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("day", IntegerType(), False)
])

# ==========================================
# SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName(f"CDP")

    # MinIO / S3A Configuration
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    # Spark Resource Configuration
    .config("spark.num.executors", "2")
    .config("spark.executor.memory", "4g")
    .config("spark.executor.cores", "2")
    .config("spark.driver.cores", "1")
    .config("spark.driver.memory", "2g")

    # SQL Configuration
    .config("spark.sql.session.timeZone", "UTC")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ==========================================
# PATHS
# ==========================================

stg_2_dim_date_path = (
    f"s3a://{SILVER_BUCKET}/{STAGE_2_DIM_DATE_PREFIX}"
)

gold_dim_date_path = (
    f"s3a://{GOLD_BUCKET}/{GOLD_DIM_DATE_PREFIX}"
)

stg_2_dim_date_df = (
    spark.read
    .schema(
        stg_2_dim_date_schema
    )
    .parquet(
        stg_2_dim_date_path
    )
)

gold_dim_date_df = (
    stg_2_dim_date_df
    .withColumn(
        "date_key",
        date_format(col("date"), "yyyyMMdd").cast(LongType())
    )
)

(
    gold_dim_date_df.write
    .mode("overwrite")
    .parquet(
        gold_dim_date_path
    )
)