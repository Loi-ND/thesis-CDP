
import argparse
import os

from datetime import datetime

from pyspark.sql import SparkSession, Row
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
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


def get_fs(spark):
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI("s3a://silver"),
        hadoop_conf
    )

    return fs


# ==========================================
# CONFIGURATION
# ==========================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

SOURCE_PREFIX = "stage_2/dim_date"
TARGET_PREFIX = "stage_2/dim_date"
TEMP_PREFIX = "stage_2/_temp_dim_date"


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
    "%Y-%m-%d"
).date()

date_str = process_date.strftime("%Y-%m-%d")

date_value = datetime.strptime(
    date_str,
    "%Y-%m-%d"
).date()

year = date_value.year
month = date_value.month
day = date_value.day

date_value = date_value.strftime("%Y-%m-%d")


# ==========================================
# PATHS
# ==========================================

input_path = f"s3a://{SILVER_BUCKET}/{SOURCE_PREFIX}"
output_path = f"s3a://{SILVER_BUCKET}/{TARGET_PREFIX}"
temp_path = f"s3a://{SILVER_BUCKET}/{TEMP_PREFIX}"


# ==========================================
# SCHEMA
# ==========================================

schema = StructType([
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
# FILESYSTEM
# ==========================================

fs = get_fs(spark)

Path = spark._jvm.org.apache.hadoop.fs.Path

input_dir = Path(input_path)
output_dir = Path(output_path)
temp_dir = Path(temp_path)


# ==========================================
# READ SOURCE DATA
# ==========================================

if fs.exists(input_dir):
    dim_date_df = (
        spark.read
        .schema(schema)
        .parquet(input_path)
    )

else:
    dim_date_df = spark.createDataFrame([], schema)


# ==========================================
# CREATE NEW RECORD
# ==========================================

new_record = [
    Row(
        date=date_value,
        year=year,
        month=month,
        day=day
    )
]

new_df = spark.createDataFrame(
    new_record,
    schema
)


# ==========================================
# TRANSFORM DATA
# ==========================================

dim_date_df = (
    dim_date_df
    .union(new_df)
    .dropDuplicates(["date"])
    .repartition(1)
)


# ==========================================
# WRITE TO TEMPORARY PATH
# ==========================================

if fs.exists(temp_dir):
    fs.delete(temp_dir, True)

dim_date_df.write.mode("overwrite").parquet(temp_path)

# ==========================================
# REPLACE TARGET DIRECTORY
# ==========================================

if fs.exists(output_dir):
    if not fs.delete(output_dir, True):
        raise RuntimeError("Không thể xóa thư mục đích cũ")

if not fs.rename(temp_dir, output_dir):
    raise RuntimeError("Rename thư mục tạm thất bại")
