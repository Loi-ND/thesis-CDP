# gold_dim_category
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType, 
    BooleanType
)
import os
import argparse
from pyspark.sql.functions import (
    col, lit, when
)


# ==================================================
# 1. CONFIGURATION
# ==================================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"

STAGE_2_DIM_CATEGORY_PREFIX = "stage_2/dim_category"
TMP_GOLD_DIM_CATEGORY_PREFIX = "_tmp_dim_category"
GOLD_DIM_CATEGORY_PREFIX = "dim_category"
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
        spark._jvm.java.net.URI("s3a://gold"),
        hadoop_conf
    )

def replace_directory(fs, temp_dir, target_dir):

    if fs.exists(target_dir):

        if not fs.delete(target_dir, True):
            raise RuntimeError(
                f"Không thể xóa thư mục: {target_dir}"
            )

    if not fs.rename(temp_dir, target_dir):
        raise RuntimeError(
            f"Rename thất bại: {temp_dir} -> {target_dir}"
        )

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
process_date_str = process_date.strftime(
    f"%Y-%m-%d"
)

# ==========================================
# SCHEMA
# ==========================================
stg_2_dim_category_schema = StructType([
    StructField("category_key", IntegerType(), False),
    StructField("category", StringType(), False)
])

gold_dim_category_schema = StructType([
    StructField("category_key", IntegerType(), False),
    StructField("category", StringType(), False),
    StructField("start_date", StringType(), False),
    StructField("end_date", StringType(), False),
    StructField("is_current", BooleanType(), False)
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

fs = get_fs(spark)

Path = spark._jvm.org.apache.hadoop.fs.Path

# ----------------------------------------------
# PATHS
# ----------------------------------------------

stg_2_dim_category_path = (
    f"s3a://{SILVER_BUCKET}/{STAGE_2_DIM_CATEGORY_PREFIX}"
)

gold_dim_category_path = (
    f"s3a://{GOLD_BUCKET}/{GOLD_DIM_CATEGORY_PREFIX}"
)

tmp_gold_dim_category_path = (
    f"s3a://{GOLD_BUCKET}/{TMP_GOLD_DIM_CATEGORY_PREFIX}"
)

gold_dim_category_dir = Path(gold_dim_category_path)
tmp_gold_dim_category_dir = Path(tmp_gold_dim_category_path)

stg_2_dim_category_df = (
    spark.read
    .schema(
        stg_2_dim_category_schema
    )
    .parquet(
        stg_2_dim_category_path
    )
)

if fs.exists(gold_dim_category_dir):
    gold_dim_category_df = (
        spark.read
        .schema(
            gold_dim_category_schema
        )
        .parquet(
            gold_dim_category_path
        )
    )
else:
    gold_dim_category_df = (
        spark.createDataFrame(
            [],
            gold_dim_category_schema
        )
    )

new_gold_dim_category_records_df = (
    stg_2_dim_category_df
    .alias("a")
    .join(
        gold_dim_category_df.alias("b"),
        on=col("a.category_key")==col("b.category_key"),
        how="left"
    )
    .where(
        col("b.category_key").isNull()
    )
    .select(
        col("a.category_key").alias("category_key"),
        col("a.category").alias("category"),
    )
    .withColumn(
        "start_date",
        lit(process_date_str)
    )
    .withColumn(
        "end_date",
        lit("9999-01-01")
    )
    .withColumn(
        "is_current",
        lit(True)
    )
)

updated_gold_dim_category_df = (
    gold_dim_category_df.alias("a")
    .join(
        stg_2_dim_category_df.alias("b"),
        on=col("a.category_key") == col("b.category_key"),
        how="left"
    )
    .withColumn(
        "end_date",
        when(
            col("b.category_key").isNull() & col("a.is_current"),
            lit(process_date_str)
        )
        .otherwise(col("a.end_date"))
    )
    .withColumn(
        "is_current",
        when(
            col("b.category_key").isNull() & col("a.is_current"),
            lit(False)
        )
        .otherwise(col("a.is_current"))
    )
    .select(
        col("a.category_key").alias("category_key"),
        col("a.category").alias("category"),
        col("a.start_date").alias("start_date"),
        col("end_date"),
        col("is_current")
    )
)
gold_dim_category_df = (
    updated_gold_dim_category_df
    .unionByName(new_gold_dim_category_records_df)
)

if fs.exists(tmp_gold_dim_category_dir):
    fs.delete(tmp_gold_dim_category_dir, True)

(
    gold_dim_category_df
    .repartition(1)
    .write
    .mode("overwrite")
    .parquet(tmp_gold_dim_category_path)
)

replace_directory(
    fs,
    tmp_gold_dim_category_dir,
    gold_dim_category_dir
)