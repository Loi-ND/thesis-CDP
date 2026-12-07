
import argparse
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DateType
)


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

source_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("phone_number", StringType(), False),
    StructField("join_date", DateType(), False)
])

phone_number_mapping_schema = StructType([
    StructField("phone_number", StringType(), False),
    StructField("customer_key", IntegerType(), False)
])


# ==========================================
# CONFIGURATION
# ==========================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

SOURCE_PREFIX = "pos/customers"
TARGET_PREFIX = "stage_1/off_customers"

PHONE_NUMBER_MAPPING_PREFIX = "stage_1/phone_number_mapping"
TEMP_PHONE_NUMBER_MAPPING_PREFIX = "stage_1/_tmp_phone_number_mapping"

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
    args.process_date, "%Y-%m-%d"
).date()

date_str = process_date.strftime("%Y-%m-%d")

year = process_date.strftime("%Y")
month = process_date.strftime("%m")
day = process_date.strftime("%d")


# ==========================================
# MINIO PATHS
# ==========================================

input_path = (
    f"s3a://{BRONZE_BUCKET}/{SOURCE_PREFIX}/"
    f"year={year}/month={month}/day={day}/data.parquet"
)

output_path = (
    f"s3a://{SILVER_BUCKET}/{TARGET_PREFIX}/"
    f"year={year}/month={month}/day={day}"
)

stg_1_phone_number_mapping_path = (
    f"s3a://{SILVER_BUCKET}/{PHONE_NUMBER_MAPPING_PREFIX}"
)

tmp_stg_1_phone_number_mapping_path = (
    f"s3a://{SILVER_BUCKET}/{TEMP_PHONE_NUMBER_MAPPING_PREFIX}"
)

# ==========================================
# SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName(f"BronzeToSilver-OffCustomers-{date_str}")

    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    .config("spark.num.executors", "2")
    .config("spark.executor.memory", "4g")
    .config("spark.executor.cores", "2")
    .config("spark.driver.cores", "1")
    .config("spark.driver.memory", "2g")

    .config("spark.sql.session.timeZone", "UTC")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


fs = get_fs(spark)

Path = spark._jvm.org.apache.hadoop.fs.Path

stg_1_phone_number_mapping_dir = Path(stg_1_phone_number_mapping_path)
tmp_stg_1_phone_number_mapping_dir = Path(tmp_stg_1_phone_number_mapping_path)
# ==========================================
# BRONZE -> SILVER
# ==========================================

try:
    print(f"Process date: {date_str}")
    print(f"Source: {input_path}")
    print(f"Target: {output_path}")

    if fs.exists(stg_1_phone_number_mapping_dir):
            stg_1_phone_number_mapping_df = (
                spark.read
                .schema(phone_number_mapping_schema)
                .parquet(
                    stg_1_phone_number_mapping_path
                )
            )
    else:
        stg_1_phone_number_mapping_df = (
            spark.createDataFrame(
                [],
                phone_number_mapping_schema
            )
        )
    current_upper_customer_key = stg_1_phone_number_mapping_df.count()

    # 1. Read Bronze Parquet
    df = (
        spark.read
        .schema(source_schema)
        .parquet(input_path)
    )

    # Nếu muốn join_date ở Silver là StringType
    df = df.withColumn(
        "join_date",
        col("join_date").cast("string")
    )

    # 2. Normalize phone_number
    df = df.withColumn(
        "phone_number",
        regexp_replace(
            col("phone_number"),
            r"^\+",
            ""
        )
    )

    phone_number_df = df.select(
        col("phone_number")
    )

    new_phone_number_df = (
        phone_number_df
        .dropDuplicates(["phone_number"])
        .join(
            stg_1_phone_number_mapping_df,
            on="phone_number",
            how="left"
        ).where(
            col("customer_key").isNull()
        ).select(
            col("phone_number")
        )
    )

    new_phone_number_mapping_rdd = (
        new_phone_number_df
        .rdd
        .zipWithIndex()
        .map(
            lambda x: (
                *x[0],
                x[1] + current_upper_customer_key
            )
        )
    )

    new_phone_number_mapping_df = (
        spark.createDataFrame(
            new_phone_number_mapping_rdd,
            phone_number_mapping_schema
        )
    )

    stg_1_phone_number_mapping_df = (
        stg_1_phone_number_mapping_df
        .unionByName(
            new_phone_number_mapping_df
        )
    )

    df = df.join(
        stg_1_phone_number_mapping_df,
        on="phone_number",
        how="inner"
    ).drop("phone_number")

    df = df.repartition(4)

    # 2. Check empty data
    if df.limit(1).count() == 0:
        raise ValueError(f"No records found for {date_str}")

    # 3. Write Silver Parquet
    (
        df.write
        .format("parquet")
        .mode("overwrite")
        .save(output_path)
    )
    (
        stg_1_phone_number_mapping_df.write
        .format("parquet")
        .mode("overwrite")
        .save(tmp_stg_1_phone_number_mapping_path)
    )

    replace_directory(
        fs, 
        tmp_stg_1_phone_number_mapping_dir,
        stg_1_phone_number_mapping_dir
    )

    print(f"Successfully processed {date_str}")
    print(f"Total records: {df.count()}")

    df.printSchema()

except Exception as e:
    print(f"ETL FAILED: {str(e)}")
    raise

finally:
    spark.stop()
