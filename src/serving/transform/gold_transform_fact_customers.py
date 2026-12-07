# gold_fact_customers
from datetime import datetime, timedelta
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    BooleanType,
    DoubleType
)
from pyspark.sql.functions import (
    col, date_format, when, sum, count
)
import os

# ==================================================
# 1. CONFIGURATION
# ==================================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

SILVER_BUCKET="silver"
GOLD_BUCKET = "gold"

STAGE_2_CUSTOMER_360_FEATURES_PREFIX = "stage_2/customer_360_features"
GOLD_FACT_CUSTOMERS_PREFIX = "fact_customers"
TMP_GOLD_FACT_CUSTOMERS_PREFIX = "_tmp_fact_customers"

# ==========================================
# CUSTOMER SPENDING THRESHOLDS (USD)
# ==========================================

LOW_SPENDING_THRESHOLD = 100
MID_SPENDING_THRESHOLD = 500
HIGH_SPENDING_THRESHOLD = 2_000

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

stg_2_customer_360_features_schema = StructType([
    StructField("customer_key", IntegerType(), False),
    StructField("snapshot_date", StringType(), False),
    StructField("is_new_customer", BooleanType(), False),
    StructField("offline_active_days_30d", LongType(), False),
    StructField("offline_revenue_30d", DoubleType(), False),
    StructField("offline_transaction_count_30d", LongType(), False),
    StructField("offline_transaction_count_30d_vs_prev_30d", LongType(), False),
    StructField("offline_revenue_30d_vs_prev_30d", DoubleType(), False),
    StructField("online_active_days_30d", LongType(), False),
    StructField("online_revenue_30d", DoubleType(), False),
    StructField("online_transaction_count_30d", LongType(), False),
    StructField("online_transaction_count_30d_vs_prev_30d", LongType(), False),
    StructField("online_revenue_30d_vs_prev_30d", DoubleType(), False),
    StructField("omni_total_spend_30d", DoubleType(), False)
])

gold_fact_customers_schema = StructType([
    StructField("date_key", LongType(), False),
    StructField("num_active_customers_in_30d", LongType(), False),
    StructField("num_customers", LongType(), False),
    StructField("num_transacting_customers", LongType(), False),
    StructField("num_new_customers", LongType(), False),
    StructField("non_spenders", LongType(), False),
    StructField("low_spenders", LongType(), False),
    StructField("mid_spenders", LongType(), False),
    StructField("high_spenders", LongType(), False),
    StructField("top_spenders", LongType(), False)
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

# ==========================================
# PATHS
# ==========================================

stg_2_customer_360_features_path = (
    f"s3a://{SILVER_BUCKET}/{STAGE_2_CUSTOMER_360_FEATURES_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

gold_fact_customers_path = (
    f"s3a://{GOLD_BUCKET}/{GOLD_FACT_CUSTOMERS_PREFIX}"
)

tmp_gold_fact_customers_path = (
    f"s3a://{GOLD_BUCKET}/{TMP_GOLD_FACT_CUSTOMERS_PREFIX}"
)

gold_fact_customers_dir = Path(gold_fact_customers_path)
tmp_gold_fact_customers_dir = Path(tmp_gold_fact_customers_path)

stg_2_customer_360_features_df = (
    spark.read
    .schema(
        stg_2_customer_360_features_schema
    )
    .parquet(
        stg_2_customer_360_features_path
    )
)

if fs.exists(gold_fact_customers_dir):
    gold_fact_customers_df = (
        spark.read
        .schema(
            gold_fact_customers_schema
        )
        .parquet(
            gold_fact_customers_path
        )
    )
else:
    gold_fact_customers_df = (
        spark.createDataFrame(
            [],
            gold_fact_customers_schema
        )
    )

new_gold_fact_customers_records_df = (
    stg_2_customer_360_features_df
    .withColumn(
        "date_key",
        date_format(col("snapshot_date"), "yyyyMMdd").cast(LongType())
    )
    .withColumn(
        "spending_segment",
        when(
            col("omni_total_spend_30d") <= 0,
            "non_spenders"
        )
        .when(
            col("omni_total_spend_30d") <= LOW_SPENDING_THRESHOLD,
            "low_spenders"
        )
        .when(
            col("omni_total_spend_30d") <= MID_SPENDING_THRESHOLD,
            "mid_spenders"
        )
        .when(
            col("omni_total_spend_30d") <= HIGH_SPENDING_THRESHOLD,
            "high_spenders"
        )
        .otherwise("top_spenders")
    )
    .groupBy(
        col("date_key")
    )
    .agg(
        sum(
            when(
                (col("offline_active_days_30d") > 0) |
                (col("online_active_days_30d") > 0), 1 
            ).otherwise(0)
        )
        .alias("num_active_customers_in_30d"),
        count(
            col("customer_key")
        )
        .alias("num_customers"),
        sum(
            when(
                col("omni_total_spend_30d") > 0,
                1
            ).otherwise(0)
        )
        .alias("num_transacting_customers"),
        sum(
            when(
                col("is_new_customer") == True,
                1
            ).otherwise(0)
        )
        .alias("num_new_customers"),
        sum(
            when(
                col("spending_segment") == "non_spenders",
                1
            ).otherwise(0)
        ).alias("non_spenders"),
        sum(
            when(
                col("spending_segment") == "low_spenders",
                1
            ).otherwise(0)
        ).alias("low_spenders"),
        sum(
            when(
                col("spending_segment") == "mid_spenders",
                1
            ).otherwise(0)
        ).alias("mid_spenders"),
        sum(
            when(
                col("spending_segment") == "high_spenders",
                1
            ).otherwise(0)
        ).alias("high_spenders"),
        sum(
            when(
                col("spending_segment") == "top_spenders",
                1
            ).otherwise(0)
        ).alias("top_spenders")
    )
    .select(
        col("date_key"),
        col("num_active_customers_in_30d"),
        col("num_customers"),
        col("num_transacting_customers"),
        col("num_new_customers"),
        col("non_spenders"),
        col("low_spenders"),
        col("mid_spenders"),
        col("high_spenders"),
        col("top_spenders")
    )
)

gold_fact_customers_df = (
    gold_fact_customers_df
    .join(
        new_gold_fact_customers_records_df.select("date_key"),
        on="date_key",
        how="left_anti"
    )
    .unionByName(
        new_gold_fact_customers_records_df
    )
)

if fs.exists(tmp_gold_fact_customers_dir):
    fs.delete(tmp_gold_fact_customers_dir)

(
    gold_fact_customers_df
    .repartition(1)
    .write
    .mode("overwrite")
    .parquet(
        tmp_gold_fact_customers_path
    )
)

replace_directory(
    fs,
    tmp_gold_fact_customers_dir,
    gold_fact_customers_dir
)