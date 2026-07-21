from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="run_dbt_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 7, 1),
    catchup=False,
) as dag:

    run_dbt = BashOperator(
        task_id="run_dbt",
        bash_command="cd /opt/airflow/ecommerce_dbt && dbt run",
    )