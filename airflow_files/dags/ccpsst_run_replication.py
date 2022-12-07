from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from airflow.models import Variable
from json import loads

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2021, 5, 2),
    'provide_context': True,
    'retries': 0,
    'retry_delay': timedelta(seconds=30)
}

# This DAG is deprecated
with DAG(dag_id='ccpsst_run_replication',
         default_args=default_args,
         schedule_interval=None,
         catchup=False,
         max_active_runs=1,
         concurrency=1) as dag:
    ccpsst_rr_data_replication_task = BashOperator(
        task_id='ccpsst_rr_data_replication_task',
        # Runs using python 2.7 system env
        bash_command='echo deprecated DAG',
        params={
        }
    )

ccpsst_rr_data_replication_task
