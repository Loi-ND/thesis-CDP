# gold_dim_date
from pyspark.sql import SparkSession
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import logging
from datetime import datetime, timedelta
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)
from pyspark.sql.functions import (
    col
)
import os, argparse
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
logger = logging.getLogger("export dim date")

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

year = process_date.strftime("%Y")
month = process_date.strftime("%m")
day = process_date.strftime(f"%d")
process_date_str = process_date.strftime(f"%Y-%m-%d")

gold_dim_date_path = (
    "s3a://gold/dim_date"
)
# ==========================================
# SCHEMA
# ==========================================


gold_dim_date_schema = StructType([
    StructField("date_key", LongType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("day", IntegerType(), False),
    StructField("date", StringType(), False)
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

gold_dim_date_df = (
    spark.read
    .schema(
        gold_dim_date_schema
    )
    .parquet(
        gold_dim_date_path
    )
)

try: 
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS cdp.stg_dim_date(
                    date_key INT,
                    year INT,
                    month INT,
                    day INT,
                    date CHAR(10)
                )
                ENGINE = OLAP
                PRIMARY KEY(date_key)
                DISTRIBUTED BY HASH(date_key) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1"
                );
                """
            )
        )

        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS cdp.dim_date(
                    date_key INT,
                    year INT,
                    month INT,
                    day INT,
                    date CHAR(10)
                )
                ENGINE = OLAP
                PRIMARY KEY(date_key)
                DISTRIBUTED BY HASH(date_key) BUCKETS 1
                PROPERTIES (
                    "replication_num" = "1"
                );
                """
            )
        )
        
        connection.execute(
            text(
                """
                TRUNCATE TABLE cdp.stg_dim_date;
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
    gold_dim_date_df
    .filter(
        col("date") == process_date_str
    )
)

(
    exported_records_df.write
    .format("starrocks")\
    .option("starrocks.fe.http.url", STARROCKS_FE_HTTP_URL)\
    .option("starrocks.fe.jdbc.url", STARROCKS_FE_JDBC_URL)\
    .option("starrocks.table.identifier", "cdp.stg_dim_date")\
    .option("starrocks.user", STARROCKS_USER)\
    .option("starrocks.password", STARROCKS_PASSWORD)\
    .mode("append")\
    .save()
)

try: 
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO cdp.dim_date
                SELECT
                    date_key,
                    year,
                    month,
                    day,
                    date
                FROM cdp.stg_dim_date;  
                """
            )
        )

        connection.execute(
            text(
                """
                DROP TABLE cdp.stg_dim_date;  
                """
            )
        )

    logger.info("Insert vào cdp.dim_date thành công.")

except SQLAlchemyError as e:
    logger.error(f"Lỗi SQLAlchemy: {e}")
    raise

except Exception as e:
    logger.exception(f"Lỗi không xác định: {e}")
    raise