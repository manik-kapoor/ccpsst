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

# Extract config values from database for the appropriate environment (See Airflow UI > Variables)
# Get the Environment this DAG is running in.  To override this set the env in this DAG, e.g. env = 'DEV'
env = Variable.get("BOE_DAG_ENV")

# Method below uses a single config for all environments, replacing the [env_name] with appropriate environment
boe_ccpsst_data_replication_config = Variable.get("BOE_CCPSST_DATA_REPLICATION_CONFIG", deserialize_json=False)
boe_ccpsst_data_replication_config = boe_ccpsst_data_replication_config.replace('[env_name]', env)
BOE_CCPSST_DATA_REPLICATION = loads(boe_ccpsst_data_replication_config)


# This DAG runs the data replication for CCPSST.
with DAG(dag_id='ccpsst_run_replication',
         default_args=default_args,
         schedule_interval=None,
         catchup=False,
         max_active_runs=1,
         concurrency=1,
		 tags=['ccpsst','data_replication']) as dag:

    ccpsst_rr_data_replication_task = BashOperator(
        task_id='ccpsst_rr_data_replication_task',
        # Runs using python 2.7 system env
        bash_command='export PYTHONPATH="$PYTHONPATH:/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; export HDP_VERSION="3.1.4.0-315";PYSPARK_DRIVER_PYTHON=python2 ' +
                     'PYSPARK_PYTHON=python2 spark-submit --master yarn --deploy-mode client ' +
                     '{{ params.spark_options }} ' +
                     '{{ params.data_replication_python_file }} ' +
                     '--app-name {{ params.app_name }} ' +
                     '--xml-hdfs-path {{ params.hdfs_xml_dir }} ' +
                     '--sender-email {{ params.sender }} ' +
                     '--recipient-email {{ params.recipients }} ' +
                     '--logs-hdfs-path {{ params.hdfs_log_dir }} ' +
                     '--gov-database {{ params.gov_database }} ' +
                     '--mil-table-name {{ params.mil_table_name }} ' +
                     '--cz-database {{ params.cz_database }} ' +
                     '--environment {{ params.env_name }}',
        params = {'app_name': BOE_CCPSST_DATA_REPLICATION["app_name"],
                  'env_name': BOE_CCPSST_DATA_REPLICATION["env_name"],
                  'data_replication_python_file': BOE_CCPSST_DATA_REPLICATION["data_replication_python_file"],
                  'sender': BOE_CCPSST_DATA_REPLICATION["sender"],
                  'recipients': BOE_CCPSST_DATA_REPLICATION["recipients"],
                  'pythonpath': BOE_CCPSST_DATA_REPLICATION["pythonpath"],
                  'hdfs_xml_dir': BOE_CCPSST_DATA_REPLICATION["hdfs_xml_dir"],
                  'hdfs_log_dir': BOE_CCPSST_DATA_REPLICATION["hdfs_log_dir"],
                  'gov_database': BOE_CCPSST_DATA_REPLICATION["gov_database"],
                  'mil_table_name': BOE_CCPSST_DATA_REPLICATION["mil_table_name"],
                  'cz_database': BOE_CCPSST_DATA_REPLICATION["cz_database"],
                  'etl_framework_egg': BOE_CCPSST_DATA_REPLICATION["etl_framework_egg"],
                  'spark_options': BOE_CCPSST_DATA_REPLICATION["spark_options"]
                  }
    )

ccpsst_rr_data_replication_task
