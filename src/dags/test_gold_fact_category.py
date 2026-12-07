# gold_fact_category.py
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

def write_gold_fact_category():
    print("Processing gold_fact_category...")
    # Đặt toàn bộ code Spark ghi Gold fact_category của bạn ở đây
    print("Completed gold_fact_category")

with DAG(
    dag_id="gold_fact_category",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    gold_fact_category_task = PythonOperator(
        task_id="write_gold_fact_category",
        python_callable=write_gold_fact_category
    )