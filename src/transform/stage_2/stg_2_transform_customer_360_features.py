from datetime import datetime, timedelta
import argparse
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, coalesce, least, count, lit, 
    count_distinct, to_date, sum, when
)
import os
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
        end_date):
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
start_previous_30d = process_date - timedelta(days=59)
end_previous_30d = process_date - timedelta(days=30)
# ==================================================
# CONFIGURATION
# ==================================================


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

SILVER_BUCKET = "silver"
ONL_CUSTOMERS_PREFIX = "stage_1/onl_customers"
ONL_CUSTOMER_EVENTS_PREFIX = "stage_1/onl_customer_events"
OFF_CUSTOMERS_PREFIX = "stage_1/off_customers"
OFF_ORDERS_PREFIX = "stage_1/off_orders"
CUSTOMER_360_FEATURES_PREFIX = "stage_2/customer_360_features"

# ==========================================
# SCHEMA
# ==========================================

stg_1_onl_customers_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("customer_key", IntegerType(), False),
    StructField("join_date", StringType(), False)
])

stg_1_off_customers_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("customer_key", IntegerType(), False),
    StructField("join_date", StringType(), False)
])

stg_1_off_orders_schema = StructType([
    StructField("customer_id", LongType(), False),
    StructField("order_id", StringType(), False),
    StructField("total_amount", DoubleType(), False),
    StructField("update_at", StringType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("day", IntegerType(), False)
])

stg_1_onl_customer_events_schema = StructType([
    StructField("user_id", IntegerType(), False),
    StructField("event_type", StringType(), False),
    StructField("category_code", StringType(), False),
    StructField("brand", StringType(), False),
    StructField("price", FloatType(), False),
    StructField("event_time", StringType(), False)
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

stg_1_off_customers_path = (
    f"s3a://{SILVER_BUCKET}/{OFF_CUSTOMERS_PREFIX}"
    f"/year={year}/month={month}/day={day}"
)

stg_1_off_orders_path = (
    f"s3a://{SILVER_BUCKET}/{OFF_ORDERS_PREFIX}"
)

stg_1_onl_customer_events_path = (
    f"s3a://{SILVER_BUCKET}/{ONL_CUSTOMER_EVENTS_PREFIX}"
)

stg_2_customer_360_features_path = (
    f"s3a://{SILVER_BUCKET}/{CUSTOMER_360_FEATURES_PREFIX}"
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

stg_1_onl_customer_events_df = (
    spark.read
    .schema(
        stg_1_onl_customer_events_schema
    )
    .parquet(
        stg_1_onl_customer_events_path
    )
)

stg_1_customers_df = (
    stg_1_onl_customers_df.alias("onl")
    .join(
        stg_1_off_customers_df.alias("off"),
        col("onl.customer_key") == col("off.customer_key"),
        "full_outer"
    )
    .select(
        coalesce(
            col("onl.customer_key"),
            col("off.customer_key")
        ).alias("customer_key"),

        col("onl.customer_id").alias("onl_customer_id"),
        col("off.customer_id").alias("off_customer_id"),

        least(
            col("onl.join_date"),
            col("off.join_date")
        ).alias("join_date")
    )
)

stg_2_customer_360_features_df = (
    stg_1_customers_df
    .withColumn(
        "is_new_customer",
        col("join_date") == snapshot_date
    )
    .withColumn(
        "snapshot_date",
        lit(snapshot_date)
    )
    .drop("join_date")
)

stg_1_off_orders_recent_30d_df = (
    filter_by_date(
        df=stg_1_off_orders_df,
        start_date=start_recent_30d,
        end_date=end_recent_30d
    )
)

stg_1_off_orders_previous_30d_df = (
    filter_by_date(
        df=stg_1_off_orders_df,
        start_date=start_previous_30d,
        end_date=end_previous_30d
    )
)

stg_2_offline_c360f_rec_30d_df = (
    stg_1_off_orders_recent_30d_df
    .groupBy(
        col("customer_id")
    )
    .agg(
        count_distinct(
            to_date(col("update_at"))
        ).alias(
            "offline_active_days_30d"
        ),
        sum(
            col("total_amount")
        ).alias(
            "offline_revenue_30d"
        ),
        count(
            col("order_id")
        ).alias(
            "offline_transaction_count_30d"
        )
    )
)

stg_2_offline_c360f_pre_30d_df = (
    stg_1_off_orders_previous_30d_df
    .groupBy(
        col("customer_id")
    )
    .agg(
        count(
            col("order_id")
        ).alias(
            "offline_transaction_count_prev_30d"
        ),
        sum(
            col("total_amount")
        ).alias(
            "offline_revenue_prev_30d"
        )
    )
)

stg_2_offline_c360f_df = (
    stg_2_offline_c360f_rec_30d_df
    .alias("a")
    .join(
        stg_2_offline_c360f_pre_30d_df.alias("b"),
        on=col("a.customer_id")==col("b.customer_id"),
        how="full_outer"
    )
    .select(
        coalesce(
            col("a.customer_id"),
            col("b.customer_id")
        ).alias("customer_id"),
        coalesce(
            col("a.offline_active_days_30d"),
            lit(0)
        ).alias("offline_active_days_30d"),
        coalesce(
            col("a.offline_revenue_30d"),
            lit(0)
        ).alias("offline_revenue_30d"),
        coalesce(
            col("a.offline_transaction_count_30d"),
            lit(0)
        ).alias("offline_transaction_count_30d"),
        coalesce(
            col("b.offline_transaction_count_prev_30d"),
            lit(0)
        ).alias("offline_transaction_count_prev_30d"),
        coalesce(
            col("b.offline_revenue_prev_30d"),
            lit(0)
        ).alias("offline_revenue_prev_30d")
    )
    .select(
        col("customer_id").alias("off_customer_id"),
        col("offline_active_days_30d"),
        col("offline_revenue_30d"),
        col("offline_transaction_count_30d"),
        (
            col("offline_transaction_count_30d") - 
            col("offline_transaction_count_prev_30d")
        ).alias("offline_transaction_count_30d_vs_prev_30d"),
        (
            col("offline_revenue_30d") - 
            col("offline_revenue_prev_30d")
        ).alias("offline_revenue_30d_vs_prev_30d")
    )
)

stg_1_onl_customer_events_recent_30d_df = (
    filter_by_date(
        df=stg_1_onl_customer_events_df,
        start_date=start_recent_30d,
        end_date=end_recent_30d
    )
)

stg_1_onl_customer_events_previous_30d_df = (
    filter_by_date(
        df=stg_1_onl_customer_events_df,
        start_date=start_previous_30d,
        end_date=end_previous_30d
    )
)

stg_2_online_c360f_rec_30d_df = (
    stg_1_onl_customer_events_recent_30d_df
    .groupBy(
        col("user_id").alias("customer_id")
    )
    .agg(
        count_distinct(
            to_date(col("event_time"))
        )
        .alias("online_active_days_30d"),
        sum(
            when(col("event_type") == "purchase", col("price"))
            .otherwise(0.0)
        )
        .alias("online_revenue_30d"),
        sum(
            when(col("event_type") == "purchase", 1).otherwise(0)
        ).alias("online_transaction_count_30d")
    )
)

stg_2_online_c360f_pre_30d_df = (
    stg_1_onl_customer_events_previous_30d_df
    .groupBy(
        col("user_id").alias("customer_id")
    )
    .agg(
        sum(
            when(col("event_type") == "purchase", col("price"))
            .otherwise(0.0)
        )
        .alias("online_revenue_prev_30d"),
        sum(
            when(col("event_type") == "purchase", 1).otherwise(0)
        ).alias("online_transaction_count_prev_30d")
    )
)

stg_2_online_c360f_df = (
    stg_2_online_c360f_rec_30d_df
    .alias("a")
    .join(
        stg_2_online_c360f_pre_30d_df.alias("b"),
        on=col("a.customer_id")==col("b.customer_id"),
        how="full_outer"
    )
    .select(
        coalesce(
            col("a.customer_id"),
            col("b.customer_id")
        ).alias("customer_id"),
        coalesce(
            col("a.online_active_days_30d"),
            lit(0)
        ).alias("online_active_days_30d"),
        coalesce(
            col("a.online_revenue_30d"),
            lit(0)
        ).alias("online_revenue_30d"),
        coalesce(
            col("a.online_transaction_count_30d"),
            lit(0)
        ).alias("online_transaction_count_30d"),
        coalesce(
            col("b.online_revenue_prev_30d"),
            lit(0)
        ).alias("online_revenue_prev_30d"),
        coalesce(
            col("b.online_transaction_count_prev_30d"),
            lit(0)
        ).alias("online_transaction_count_prev_30d")
    )
    .select(
        col("customer_id").alias("onl_customer_id"),
        col("online_active_days_30d"),
        col("online_revenue_30d"),
        col("online_transaction_count_30d"),
        (
            col("online_transaction_count_30d") - 
            col("online_transaction_count_prev_30d")
        )
        .alias("online_transaction_count_30d_vs_prev_30d"),
        (
            col("online_revenue_30d") - 
            col("online_revenue_prev_30d")
        )
        .alias("online_revenue_30d_vs_prev_30d")
    )
)

stg_2_customer_360_features_df = (
    stg_2_customer_360_features_df.alias("c")

    # Join online features
    .join(
        stg_2_online_c360f_df.alias("onl"),
        col("c.onl_customer_id") == col("onl.onl_customer_id"),
        "left"
    )

    # Join offline features
    .join(
        stg_2_offline_c360f_df.alias("off"),
        col("c.off_customer_id") == col("off.off_customer_id"),
        "left"
    )

    .select(
        # Customer information
        col("c.customer_key"),
        col("c.snapshot_date"),
        col("c.is_new_customer").alias("is_new_customer"),
        # Offline features
        coalesce(
            col("off.offline_active_days_30d"),
            lit(0)
        ).alias("offline_active_days_30d"),

        coalesce(
            col("off.offline_revenue_30d"),
            lit(0.0)
        ).alias("offline_revenue_30d"),

        coalesce(
            col("off.offline_transaction_count_30d"),
            lit(0)
        ).alias("offline_transaction_count_30d"),

        coalesce(
            col("off.offline_transaction_count_30d_vs_prev_30d"),
            lit(0)
        ).alias("offline_transaction_count_30d_vs_prev_30d"),

        coalesce(
            col("off.offline_revenue_30d_vs_prev_30d"),
            lit(0.0)
        ).alias("offline_revenue_30d_vs_prev_30d"),

        
        # Online features
        coalesce(
            col("onl.online_active_days_30d"),
            lit(0)
        ).alias("online_active_days_30d"),

        coalesce(
            col("onl.online_revenue_30d"),
            lit(0.0)
        ).alias("online_revenue_30d"),

        coalesce(
            col("onl.online_transaction_count_30d"),
            lit(0)
        ).alias("online_transaction_count_30d"),

        coalesce(
            col("onl.online_transaction_count_30d_vs_prev_30d"),
            lit(0)
        ).alias("online_transaction_count_30d_vs_prev_30d"),

        coalesce(
            col("onl.online_revenue_30d_vs_prev_30d"),
            lit(0.0)
        ).alias("online_revenue_30d_vs_prev_30d"),
        
        # Omni channel
        (
            coalesce(col("off.offline_revenue_30d"), lit(0.0)) +
            coalesce(col("onl.online_revenue_30d"), lit(0.0))
        ).alias("omni_total_spend_30d")
    )
)

(
    stg_2_customer_360_features_df.write
    .mode("overwrite")
    .parquet(
        stg_2_customer_360_features_path
    )
)