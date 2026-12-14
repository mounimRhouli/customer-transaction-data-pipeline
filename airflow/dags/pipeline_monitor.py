"""Optional local Airflow alert: task failure makes unhealthy state visible in the UI."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id='customer_transaction_monitor',
    description='Report failed, stale or outdated pipeline runs in Airflow',
    start_date=datetime(2025, 1, 1),
    schedule='@hourly',
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 0},
    tags=['transactions', 'monitoring'],
) as dag:
    check = BashOperator(
        task_id='check_pipeline_health',
        bash_command='python /opt/pipeline/spark/monitor.py',
        execution_timeout=timedelta(minutes=2),
    )
