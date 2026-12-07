# stage_2_dim_category_and_dim_brand

import argparse
import os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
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


def get_fs(spark: SparkSession):
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    return spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jvm.java.net.URI("s3a://silver"),
        hadoop_conf
    )


# ==========================================
# CONFIGURATION
# ==========================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

SILVER_BUCKET = "silver"

SOURCE_PREFIX = "stage_1/onl_products"
TARGET_PREFIX_CATEGORY = "stage_2/dim_category"
TEMP_PREFIX_CATEGORY = "stage_2/_tmp_dim_category"

TARGET_PREFIX_BRAND = "stage_2/dim_brand"
TEMP_PREFIX_BRAND = "stage_2/_tmp_dim_brand"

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


year = process_date.strftime("%Y")
month = process_date.strftime("%m")
day = process_date.strftime(f"%d")

# ==========================================
# PATHS
# ==========================================


input_path = (
    f"s3a://{SILVER_BUCKET}/{SOURCE_PREFIX}/year={year}/month={month}/day={day}"
)
tmp_dim_categroy_path = (
    f"s3a://{SILVER_BUCKET}/{TEMP_PREFIX_CATEGORY}"
)
dim_category_path = (
    f"s3a://{SILVER_BUCKET}/{TARGET_PREFIX_CATEGORY}"
)
tmp_dim_brand_path = (
    f"s3a://{SILVER_BUCKET}/{TEMP_PREFIX_BRAND}"
)
dim_brand_path = (
    f"s3a://{SILVER_BUCKET}/{TARGET_PREFIX_BRAND}"
)

# ==========================================
# SCHEMA
# ==========================================


stg_1_onl_products_schema = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("category_code", StringType(), False),
    StructField("brand", StringType(), False)
])

stg_2_dim_category_schema = StructType([
    StructField("category_key", IntegerType(), False),
    StructField("category", StringType(), False)
])

stg_2_dim_brand_schema = StructType([
    StructField("brand_key", IntegerType(), False),
    StructField("brand", StringType(), False)
])

# ==========================================
# SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("stg_2_dim_category_and_dim_brand")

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

fs = get_fs(spark)

Path = spark._jvm.org.apache.hadoop.fs.Path

stg_2_dim_categroy_dir = Path(dim_category_path)
stg_2_dim_brand_dir = Path(dim_brand_path)
stg_2_tmp_dim_category_dir = Path(tmp_dim_categroy_path)
stg_2_tmp_dim_brand_dir = Path(tmp_dim_brand_path)

stg_1_onl_products = (
    spark.read
    .schema(stg_1_onl_products_schema)
    .parquet(input_path)
)

if fs.exists(stg_2_dim_categroy_dir):
    stg_2_dim_category_df = (
        spark.read
        .schema(stg_2_dim_category_schema)
        .parquet(dim_category_path)
    )
else:
    stg_2_dim_category_df = spark.createDataFrame(
        [], 
        stg_2_dim_category_schema
    )

if fs.exists(stg_2_dim_brand_dir):
    stg_2_dim_brand_df = (
        spark.read
        .schema(stg_2_dim_brand_schema)
        .parquet(dim_brand_path)
    )
else:
    stg_2_dim_brand_df = spark.createDataFrame(
        [], 
        stg_2_dim_brand_schema
    )

stg_1_brand_df = (
    stg_1_onl_products
    .select(
        col("brand")
    )
    .drop_duplicates(["brand"])
)

stg_1_category_df = (
    stg_1_onl_products
    .select(
        col("category_code").alias("category")
    )
    .drop_duplicates(["category"])
)

new_stg_2_dim_category_category_only = (
    stg_1_category_df.join(
        stg_2_dim_category_df,
        on="category",
        how="left"
    )
    .where(col("category_key").isNull())
    .select(
        col("category")
    )
)
new_stg_2_dim_brand_brand_only = (
    stg_1_brand_df.join(
        stg_2_dim_brand_df,
        on="brand",
        how="left"
    )
    .where(col("brand_key").isNull())
    .select(
        col("brand")
    )
)

stg_2_dim_category_current_max_index = stg_2_dim_category_df.count()
stg_2_dim_brand_current_max_index = stg_2_dim_brand_df.count()

new_stg_2_dim_category_indexed_rdd = (
    new_stg_2_dim_category_category_only
    .rdd
    .zipWithIndex()
    .map( 
        lambda x: (
            x[1] + stg_2_dim_category_current_max_index,
            x[0]["category"]
        )
    )
)

new_stg_2_dim_brand_indexed_rdd = (
    new_stg_2_dim_brand_brand_only
    .rdd
    .zipWithIndex()
    .map(lambda x: (
        x[1] + stg_2_dim_brand_current_max_index,
        *x[0]
        )
    )
)

new_stg_2_dim_category_records_df = (
    spark.createDataFrame(
        new_stg_2_dim_category_indexed_rdd,
        stg_2_dim_category_schema
    )
)

new_stg_2_dim_brand_records_df = (
    spark.createDataFrame(
        new_stg_2_dim_brand_indexed_rdd,
        stg_2_dim_brand_schema
    )
)

stg_2_dim_category_df = (
    stg_2_dim_category_df
    .union(
        new_stg_2_dim_category_records_df
    )
)

stg_2_dim_brand_df = (
    stg_2_dim_brand_df
    .union(
        new_stg_2_dim_brand_records_df
    )
)

if fs.exists(stg_2_tmp_dim_category_dir):
    fs.delete(stg_2_tmp_dim_category_dir, True)

(
    stg_2_dim_category_df
    .repartition(1)
    .write
    .mode("overwrite")
    .parquet(tmp_dim_categroy_path)
)

if fs.exists(stg_2_dim_categroy_dir):
    if not fs.delete(stg_2_dim_categroy_dir, True):
        raise RuntimeError("Không thể xóa thư mục đích cũ")

if not fs.rename(
    stg_2_tmp_dim_category_dir, 
    stg_2_dim_categroy_dir
    ):
    raise RuntimeError("Rename thư mục tạm thất bại")

if fs.exists(stg_2_tmp_dim_brand_dir):
    fs.delete(stg_2_tmp_dim_brand_dir, True)

(
    stg_2_dim_brand_df
    .repartition(1)
    .write
    .mode("overwrite")
    .parquet(tmp_dim_brand_path)
)

if fs.exists(stg_2_dim_brand_dir):
    if not fs.delete(stg_2_dim_brand_dir, True):
        raise RuntimeError("Không thể xóa thư mục đích cũ")

if not fs.rename(
    stg_2_tmp_dim_brand_dir, 
    stg_2_dim_brand_dir
    ):
    raise RuntimeError("Rename thư mục tạm thất bại")