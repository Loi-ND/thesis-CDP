# gold_fact_category
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType
)
import argparse
import os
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
# CONFIGURATION
# ==================================================


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]


SILVER_BUCKET="silver"
GOLD_BUCKET = "gold"

STAGE_2_FACT_CATEGORY_PREFIX = "stage_2/fact_category"
GOLD_FACT_CATEGORY_PREFIX = "fact_category"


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
snapshot_date = process_date.strftime(
    f"%Y-%m-%d"
)

# ==========================================
# SCHEMA
# ==========================================

stg_2_fact_category_schema = StructType([
    StructField("category_key", IntegerType(), False),
    StructField("snapshot_date", StringType(), False),
    StructField("revenue_onl_30d", DoubleType(), False),
    StructField("revenue_off_30d", DoubleType(), False),
    StructField("affinity_per_customer_30d", DoubleType(), False),
    StructField("affinity_30d", DoubleType(), False),
    StructField("num_onl_view_30d", LongType(), False),
    StructField("num_onl_carts_30d", LongType(), False),
    StructField("num_onl_purchases_30d", LongType(), False),
    StructField("num_off_purchases_30d", LongType(), False)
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

stg_2_fact_category_path = (
    f"s3a://{SILVER_BUCKET}/{STAGE_2_FACT_CATEGORY_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

gold_fact_category_path = (
    f"s3a://{GOLD_BUCKET}/{GOLD_FACT_CATEGORY_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)
stg_2_fact_category_df = (
    spark.read
    .schema(
        stg_2_fact_category_schema
    )
    .parquet(
        stg_2_fact_category_path
    )
)

gold_fact_category_df = (
    stg_2_fact_category_df
    .withColumn(
        "date_key",
        date_format(col("snapshot_date"), "yyyyMMdd").cast(LongType())
    )
    .drop("snapshot_date")
)

(
    gold_fact_category_df.write
    .mode("overwrite")
    .parquet(
        gold_fact_category_path
    )
)