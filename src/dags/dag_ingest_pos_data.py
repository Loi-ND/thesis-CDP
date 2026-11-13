import os
from datetime import datetime, timedelta

from utils.slack_alert import (slack_notification_on_failure,
                                slack_notification_on_success)
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PYTHON = ".venv/bin/python"
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME")
WORK_DIR = "/workspace"
OPS_DIR = "ingestion"

ingest_ops_customers_table_path = os.path.join(WORK_DIR, OPS_DIR, "ingest_ops_customers_table.py")
ingest_ops_products_table_path = os.path.join(WORK_DIR, OPS_DIR, "ingest_ops_products_table.py")
python = os.path.join(AIRFLOW_HOME, PYTHON)

import os
from datetime import datetime, timedelta

from utils.slack_alert import (
    slack_notification_on_failure,
    slack_notification_on_success,
)

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


# ==========================================
# CONFIGURATION
# ==========================================

PYTHON = ".venv/bin/python"
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME")
WORK_DIR = "/workspace"
OPS_DIR = "ingestion"

python = os.path.join(AIRFLOW_HOME, PYTHON)

ingest_pos_customers_table_path = os.path.join(
    WORK_DIR, OPS_DIR, "ingest_pos_customers_table.py"
)

ingest_pos_orders_and_order_item_table_path = os.path.join(
    WORK_DIR, OPS_DIR, "ingest_pos_orders_and_order_item_table.py"
)
# ==========================================
# DAG
# ==========================================

default_args = {
    "owner": "admin",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": slack_notification_on_failure,
}

with DAG(
    dag_id="ingest_pos_tables",
    default_args=default_args,
    description="Ingest POS tables into Bronze layer",
    start_date=datetime(2019, 1, 1),
    schedule=None,
    catchup=False,
    on_success_callback=slack_notification_on_success,
    tags=["ingestion", "pos"],
) as dag:

    ingest_pos_customers_table = BashOperator(
        task_id="ingest_pos_customers_table",
        bash_command=(
            f"{python} {ingest_pos_customers_table_path}"
            " --ingest_date {{ ds }}"),
        execution_timeout = timedelta(minutes=10)
    )

    ingest_pos_orders_and_order_item_table = BashOperator(
        task_id="ingest_pos_orders_and_order_item_table",
        bash_command=(
            f"{python} {ingest_pos_orders_and_order_item_table_path}"
            " --ingest_date {{ ds }}"),
        execution_timeout = timedelta(minutes=10)
    )

    ingest_pos_customers_table >> ingest_pos_orders_and_order_item_table