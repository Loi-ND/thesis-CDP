# gold_fact_customers
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import logging
from datetime import datetime, timedelta
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType
)
from pyspark.sql import SparkSession
import argparse
import os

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

_LOG_FMT = '%(asctime)s - [%(levelname)s] - %(name)s - %(message)s'
logging.basicConfig(
    level=logging.INFO,
    format=_LOG_FMT
)
logger = logging.getLogger("export fact customers")

# ==================================================
# CONFIGURATION
# ==================================================


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

STARROCKS_FE_HTTP_URL = os.environ.get("STARROCKS_FE_HTTP_URL")
STARROCKS_FE_JDBC_URL = os.environ.get("STARROCKS_FE_JDBC_URL")
STARROCKS_USER = os.environ.get("STARROCKS_USER")
STARROCKS_PASSWORD = os.environ.get("STARROCKS_PASSWORD")
STARROCKS_URL = os.environ.get("STARROCKS_URL")

engine = create_engine(STARROCKS_URL)
process_date = datetime.strptime(
    "2019-10-01",
    f"%Y-%m-%d"
)

year = process_date.strftime("%Y")
month = process_date.strftime("%m")
day = process_date.strftime(f"%d")
process_date_key = process_date.strftime(f"%Y%m%d")

gold_fact_customers_path = (
    "s3a://gold/fact_customers"
)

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

gold_fact_customers_df = (
    spark.read
    .schema(
        gold_fact_customers_schema
    )
    .parquet(
        gold_fact_customers_path
    )
)

try: 
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS cdp.fact_customers (
                    date_key BIGINT NOT NULL,
                    num_active_customers_in_30d BIGINT NOT NULL,
                    num_customers BIGINT NOT NULL,
                    num_transacting_customers BIGINT NOT NULL,
                    num_new_customers BIGINT NOT NULL,
                    non_spenders BIGINT NOT NULL,
                    low_spenders BIGINT NOT NULL,
                    mid_spenders BIGINT NOT NULL,
                    high_spenders BIGINT NOT NULL,
                    top_spenders BIGINT NOT NULL
                )
                ENGINE = OLAP
                PRIMARY KEY (date_key)
                DISTRIBUTED BY HASH (date_key) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1"
                );
                """
            )
        )
        
        connection.execute(
            text(
                f"""
                DELETE FROM cdp.fact_customers
                WHERE date_key = {process_date_key};
                """
            )
        )
except SQLAlchemyError as e:
    logger.error(f"Lỗi SQLAlchemy: {e}")
    raise

except Exception as e:
    logger.exception(f"Lỗi không xác định: {e}")
    raise

exported_records_df = (
    gold_fact_customers_df.filter(
        f"date_key={process_date_key}"
    )
)

(
    exported_records_df.write
    .format("starrocks")\
    .option("starrocks.fe.http.url", STARROCKS_FE_HTTP_URL)\
    .option("starrocks.fe.jdbc.url", STARROCKS_FE_JDBC_URL)\
    .option("starrocks.table.identifier", "cdp.fact_customers")\
    .option("starrocks.user", STARROCKS_USER)\
    .option("starrocks.password", STARROCKS_PASSWORD)\
    .mode("append")\
    .save()
)

logger.info("Insert vào cdp.fact_customers thành công.")