
import argparse
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import element_at, split, coalesce, lit, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    FloatType
)


def validate_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return value
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"Invalid date: '{value}'. Expected format: YYYY-MM-DD"
        )


# ==========================================
# CONFIGURATION
# ==========================================

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

SOURCE_PREFIX = "ops/customer-events"
TARGET_PREFIX = "stage_1/onl_customer_events"


# ==========================================
# SCHEMA
# ==========================================

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", FloatType(), True)
])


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
    f"year={year}/month={month}/day={day}"
)

output_path = (
    f"s3a://{SILVER_BUCKET}/{TARGET_PREFIX}/"
    f"year={year}/month={month}/day={day}"
)

# ==========================================
# SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName(f"BronzeToSilver-{date_str}")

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


# ==========================================
# BRONZE -> SILVER
# ==========================================

try:
    print(f"Process date: {date_str}")
    print(f"Source: {input_path}")
    print(f"Target: {output_path}")

    # 1. Read Bronze JSON with explicit schema
    df = (
        spark.read
        .schema(schema)
        .option("multiLine", "false")
        .json(input_path)
    )

    df = df.repartition(1)


    # 3. Extract the last category level
    df = df.repartition(1)
    
    # 2. Extract the last category level
    df = df.withColumn(
        "category_code",
        coalesce(
            element_at(split("category_code", r"\."), -1),
            lit("Unknown")
        )
    )

    # 3. Handle null brand
    df = df.withColumn(
        "brand",
        coalesce(
            col("brand"),
            lit("Unknown")
        )
    )
    # 4. Write Silver Parquet
    (
        df.write
        .format("parquet")
        .mode("overwrite")
        .save(output_path)
    )

    print(f"Successfully processed {date_str}")
    print(f"Total records: {df.count()}")

    df.printSchema()

except Exception as e:
    print(f"ETL FAILED: {str(e)}")
    raise

finally:
    spark.stop()
