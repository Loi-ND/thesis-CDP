# stg_2_customer_category_interest
from datetime import datetime, timedelta
import os
import argparse
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, coalesce, lit, sum, when
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    FloatType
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
    
def filter_by_date(
        df: DataFrame, 
        start_date, 
        end_date) -> DataFrame:
    start_year = start_date.year
    start_month = start_date.month
    start_day = start_date.day

    end_year = end_date.year
    end_month = end_date.month
    end_day = end_date.day

    return df.filter(
        (
            (col("year") > start_year) |
            (
                (col("year") == start_year) &
                (col("month") > start_month)
            ) |
            (
                (col("year") == start_year) &
                (col("month") == start_month) &
                (col("day") >= start_day)
            )
        ) &
        (
            (col("year") < end_year) |
            (
                (col("year") == end_year) &
                (col("month") < end_month)
            ) |
            (
                (col("year") == end_year) &
                (col("month") == end_month) &
                (col("day") <= end_day)
            )
        )
    ).drop(
        "year",
        "month",
        "day"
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
snapshot_date = process_date.strftime(
    f"%Y-%m-%d"
)

start_recent_30d = process_date - timedelta(days=29)
end_recent_30d = process_date

# ==================================================
# CONFIGURATION
# ==================================================


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

SILVER_BUCKET = "silver"
ONL_CUSTOMERS_PREFIX = "stage_1/onl_customers"
ONL_CUSTOMER_EVENTS_PREFIX = "stage_1/onl_customer_events"
ONL_PRODUCTS_PREFIX = "stage_1/onl_products"

OFF_ORDERS_PREFIX = "stage_1/off_orders"
OFF_ORDER_ITEM_PREFIX = "stage_1/off_order_item"
OFF_CUSTOMERS_PREFIX = "stage_1/off_customers"

CUSTOMER_CATEGORY_INTEREST_PREFIX = "stage_2/customer_category_interest"

# ==========================================
# SCHEMA
# ==========================================

stg_1_onl_customers_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("customer_key", IntegerType(), False)
])

stg_1_onl_customer_events_schema = StructType([
    StructField("user_id", IntegerType(), False),
    StructField("event_type", StringType(), False),
    StructField("category_code", StringType(), False),
    StructField("brand", StringType(), False),
    StructField("price", FloatType(), False),
    StructField("event_time", StringType(), False)
])

stg_1_onl_products_schema = StructType([
    StructField("product_id", LongType(), False),
    StructField("category_code", StringType(), False),
    StructField("brand", StringType(), False)
])

stg_1_off_customers_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("customer_key", IntegerType(), False)
])

stg_1_off_orders_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("order_id", StringType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("day", IntegerType(), False)
])

stg_1_off_order_item_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("product_id", LongType(), False),
    StructField("quantity", LongType(), False),
    StructField("unit_price", DoubleType(), False)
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

stg_1_onl_customers_path = (
    f"s3a://{SILVER_BUCKET}/{ONL_CUSTOMERS_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

stg_1_onl_customer_events_path = (
    f"s3a://{SILVER_BUCKET}/{ONL_CUSTOMER_EVENTS_PREFIX}"
)

stg_1_onl_products_path = (
    f"s3a://{SILVER_BUCKET}/{ONL_PRODUCTS_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

stg_1_off_customers_path = (
    f"s3a://{SILVER_BUCKET}/{OFF_CUSTOMERS_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

stg_1_off_orders_path = (
    f"s3a://{SILVER_BUCKET}/{OFF_ORDERS_PREFIX}"
)

stg_1_off_order_item_path = (
    f"s3a://{SILVER_BUCKET}/{OFF_ORDER_ITEM_PREFIX}"
)

stg_2_customer_category_interest_path = (
    f"s3a://{SILVER_BUCKET}/{CUSTOMER_CATEGORY_INTEREST_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

stg_1_onl_customers_df = (
    spark.read
    .schema(
        stg_1_onl_customers_schema
    )
    .parquet(
        stg_1_onl_customers_path
    )
)

stg_1_onl_customer_events_df = (
    spark.read
    .schema(
        stg_1_onl_customer_events_schema
    )
    .parquet(
        stg_1_onl_customer_events_path
    )
)

stg_1_onl_products_df = (
    spark.read
    .schema(
        stg_1_onl_products_schema
    )
    .parquet(
        stg_1_onl_products_path
    )
)

stg_1_off_customers_df = (
    spark.read
    .schema(
        stg_1_off_customers_schema
    )
    .parquet(
        stg_1_off_customers_path
    ) 
)

stg_1_off_orders_df = (
    spark.read
    .schema(
        stg_1_off_orders_schema
    )
    .parquet(
        stg_1_off_orders_path
    )
)

stg_1_off_order_item_df = (
    spark.read
    .schema(
        stg_1_off_order_item_schema
    )
    .parquet(
        stg_1_off_order_item_path
    )  
)

stg_1_onl_customer_events_recent_30d_df = (
    filter_by_date(
        df=stg_1_onl_customer_events_df,
        start_date=start_recent_30d,
        end_date=end_recent_30d
    )
)

stg_1_off_orders_recent_30d_df = (
    filter_by_date(
        df=stg_1_off_orders_df,
        start_date=start_recent_30d,
        end_date=end_recent_30d
    ) 
)

stg_1_off_order_item_recent_30d_df = (
    filter_by_date(
        df=stg_1_off_order_item_df,
        start_date=start_recent_30d,
        end_date=end_recent_30d
    )
)

stg_1_customers_reference_df = (
    stg_1_onl_customers_df.alias("a")
    .join(
        stg_1_off_customers_df.alias("b"),
        on=col("a.customer_key")==col("b.customer_key"),
        how="full_outer"
    )
    .select(
        coalesce(
            col("a.customer_key"),
            col("b.customer_key")
        ).alias("customer_key"),
        col("a.customer_id").alias("onl_customer_id"),
        col("b.customer_id").alias("off_customer_id")
    )
)

stg_1_order_category_df = (
    stg_1_off_orders_recent_30d_df.alias("a")
    .join(
        stg_1_off_order_item_recent_30d_df.alias("b"),
        on=col("a.order_id")==col("b.order_id"),
        how="inner"
    )
    .join(
        stg_1_onl_products_df.alias("c"),
        on=col("b.product_id")==col("c.product_id"),
        how="inner"
    )
    .select(
        col("a.customer_id").alias("off_customer_id"),
        col("c.category_code").alias("category"),
        (
            col("b.quantity") * col("b.unit_price")
        ).alias("amount")
    )
)

stg_2_onl_customer_category_interest_df = (
    stg_1_onl_customer_events_recent_30d_df
    .groupBy(
        col("user_id").alias("onl_customer_id"),
        col("category_code").alias("category")
    )
    .agg(
        sum(
            when(col("event_type") == "view", 0.05)
            .when(col("event_type") == "cart", 0.25)
            .when(col("event_type") == "purchase", 0.7)
            .otherwise(0.0)
        )
        .alias("onl_category_affinity_scores_30d"),
        sum(
            when(col("event_type") == "purchase", col("price"))
            .otherwise(0.0)
        )
        .alias("onl_spend_amount_30d")
    )
    .alias("a")
    .join(
        stg_1_customers_reference_df.alias("b"),
        on=col("a.onl_customer_id")==col("b.onl_customer_id"),
        how="left"
    )
    .select(
        col("b.customer_key")
        .alias("customer_key"),
        col("a.category")
        .alias("category"),
        col("a.onl_category_affinity_scores_30d")
        .alias("onl_category_affinity_scores_30d"),
        col("a.onl_spend_amount_30d")
        .alias("onl_spend_amount_30d")
    )
)

stg_2_off_customer_category_interest_df = (
    stg_1_order_category_df
    .groupBy(
        col("off_customer_id"),
        col("category")
    )
    .agg(
        sum(
            lit(0.7)
        )
        .alias("off_category_affinity_scores_30d"),
        sum(
            col("amount")
        )
        .alias("off_spend_amount_30d")
    )
    .alias("a")
    .join(
        stg_1_customers_reference_df.alias("b"),
        on=col("a.off_customer_id")==col("b.off_customer_id"),
        how="left"
    )
    .select(
        col("b.customer_key")
        .alias("customer_key"),
        col("a.category")
        .alias("category"),
        col("a.off_category_affinity_scores_30d")
        .alias("off_category_affinity_scores_30d"),
        col("a.off_spend_amount_30d")
        .alias("off_spend_amount_30d")
    )
)

stg_2_customer_category_interest_df = (
    stg_2_onl_customer_category_interest_df
    .alias("a")
    .join(
        stg_2_off_customer_category_interest_df
        .alias("b"),
        on=(
            (col("a.customer_key")==col("b.customer_key")) &
            (col("a.category")==col("b.category"))
        ),
        how="full_outer"
    )
    .select(
        coalesce(
            col("a.customer_key"),
            col("b.customer_key")
        )
        .alias("customer_key"),
        coalesce(
            col("a.category"),
            col("b.category")
        )
        .alias("category"),
        coalesce(
            col("a.onl_category_affinity_scores_30d"),
            lit(0.0)
        )
        .alias("onl_category_affinity_scores_30d"),
        coalesce(
            col("a.onl_spend_amount_30d"),
            lit(0.0)
        )
        .alias("onl_spend_amount_30d"),
        coalesce(
            col("b.off_category_affinity_scores_30d"),
            lit(0.0)
        )
        .alias("off_category_affinity_scores_30d"),
        coalesce(
            col("b.off_spend_amount_30d"),
            lit(0.0)
        )
        .alias("off_spend_amount_30d")
    )
    .withColumn(
        "snapshot_date",
        lit(snapshot_date)
    )
    .withColumn(
        "category_spend_amount_30d",
        col("onl_spend_amount_30d") + 
        col("off_spend_amount_30d")
    )
    .withColumn(
        "category_spend_share_30d",
        when(
            sum("category_spend_amount_30d").over(
                Window.partitionBy("customer_key")
            ) > 0,
            col("category_spend_amount_30d") /
            sum("category_spend_amount_30d").over(
                Window.partitionBy("customer_key")
            )
        ).otherwise(lit(0.0))
    )
    .select(
        col("customer_key"),
        col("snapshot_date"),
        col("category"),
        (
            col("onl_category_affinity_scores_30d") + 
            col("off_category_affinity_scores_30d")
        )
        .alias("category_affinity_scores_30d"),
        col("category_spend_share_30d")
    )
)

(
    stg_2_customer_category_interest_df
    .write
    .mode("overwrite")
    .parquet(
        stg_2_customer_category_interest_path
    )
)