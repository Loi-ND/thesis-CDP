# gold_dim_date.py
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

def write_gold_dim_date():
    print("Processing gold_dim_date...")
    # Đặt toàn bộ code Spark ghi Gold dim_date của bạn ở đây
    print("Completed gold_dim_date")

with DAG(
    dag_id="gold_dim_date",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    gold_dim_date_task = PythonOperator(
        task_id="write_gold_dim_date",
        python_callable=write_gold_dim_date
    )

    trigger_gold_fact_category = TriggerDagRunOperator(
        task_id="trigger_gold_fact_category",
        trigger_dag_id="gold_fact_category",
        trigger_run_id="abc",
        wait_for_completion=True,
        reset_dag_run=True,
        poke_interval=5
    )

    gold_dim_date_task >> trigger_gold_fact_category