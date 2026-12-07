import os
from datetime import datetime, timedelta
from utils.slack_alert import (slack_notification_on_failure,
                                slack_notification_on_success)
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

PYTHON = ".venv/bin/python"
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME")
WORK_DIR = "/workspace"
TRANSFORM_DIR = "transform"
SERVING_DIR = "serving"