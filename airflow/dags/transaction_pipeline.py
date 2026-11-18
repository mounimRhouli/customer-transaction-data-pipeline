from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="customer_transaction_analytics",
    description="Refresh customer and category metrics from a transaction snapshot",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["transactions", "pyspark"],
) as dag:
    refresh = BashOperator(
        task_id="refresh_analytics",
        bash_command="python /opt/pipeline/spark/transform.py /opt/pipeline/data/transactions.csv",
    )
