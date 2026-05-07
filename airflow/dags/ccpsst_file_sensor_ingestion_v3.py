from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from operators.file_sensor import OmegaFileSensor
from datetime import datetime, timedelta

default_args = {
    'owner': 'zdp-one-fb1793',
    'depends_on_past': False,
    'start_date': datetime(2021, 5, 2),
    'provide_context': True,
    'retries': 0,
    'retry_delay': timedelta(seconds=30)
}


def ccpsst_variable_setup(ti):
    from airflow.models import Variable
    from json import loads

    # Extract config values from database for the appropriate environment (See Airflow UI > Variables)
    # Get the Environment this DAG is running in.  To override this set the env in the DAG, e.g. env = 'DEV'
    env = Variable.get("BOE_DAG_ENV")
    lz_env = Variable.get("BOE_DAG_ENV_LZ")
    # Get the relevant tech support distribution list for the appropriate environment.
    # To override this set the env in the DAG, e.g. tech_email = 'xxxx@bankofengland.co.uk'
    tech_email = Variable.get("BOE_TECH_EMAIL")
    python_venv_path = Variable.get("BOE_PYTHON_VENV_PATH")

    # Method below uses a single config file for all environments, replacing the [env_name] with appropriate environment
    boe_ccpsst_etl_pipeline_config = Variable.get("BOE_CCPSST_ETL_PIPELINE_CONFIG", deserialize_json=False)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[env_name]', env)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[lz_env_name]', lz_env)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[tech_email]', tech_email)
    BOE_CCPSST_ETL_PIPELINE = loads(boe_ccpsst_etl_pipeline_config)

    ti.xcom_push(key='ccpsst_manifest_etl_path', value=BOE_CCPSST_ETL_PIPELINE["ccpsst_manifest_etl_path"])
    ti.xcom_push(key='ccpsst_xml_etl_path', value=BOE_CCPSST_ETL_PIPELINE["ccpsst_xml_etl_path"])
    ti.xcom_push(key='config_json_file', value=BOE_CCPSST_ETL_PIPELINE["config_json_file"])
    ti.xcom_push(key='destination_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"])
    ti.xcom_push(key='env_name', value=BOE_CCPSST_ETL_PIPELINE["env_name"])
    ti.xcom_push(key='etl_framework_egg', value=BOE_CCPSST_ETL_PIPELINE["etl_framework_egg"])
    ti.xcom_push(key='file_pattern', value=BOE_CCPSST_ETL_PIPELINE["file_pattern"])
    ti.xcom_push(key='hdfs_manifest_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_manifest_dir"])
    ti.xcom_push(key='hdfs_xml_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_xml_dir"])
    ti.xcom_push(key='local_log_path', value=BOE_CCPSST_ETL_PIPELINE["local_log_path"])
    ti.xcom_push(key='plugins_path', value=BOE_CCPSST_ETL_PIPELINE["plugins_path"])
    ti.xcom_push(key='pre_ingest_python_file', value=BOE_CCPSST_ETL_PIPELINE["pre_ingest_python_file"])
    ti.xcom_push(key='python_path', value=BOE_CCPSST_ETL_PIPELINE["python_path"])
    ti.xcom_push(key='recipients', value=BOE_CCPSST_ETL_PIPELINE["recipients"])
    ti.xcom_push(key='sender', value=BOE_CCPSST_ETL_PIPELINE["sender"])
    ti.xcom_push(key='source_dir', value=BOE_CCPSST_ETL_PIPELINE["source_dir"])
    ti.xcom_push(key='python_venv_path', value=python_venv_path)


with DAG(dag_id='ccpsst_file_sensor_ingestion_v3',
         default_args=default_args,
         schedule_interval=None,
         catchup=False,
         max_active_runs=1,
         concurrency=1,
         tags=['ccpsst', 'file_sensor']) as dag:
    
    ccpsst_variable_setup_task = PythonOperator(
        task_id='ccpsst_variable_setup_task',
        python_callable=ccpsst_variable_setup
    )

    ccpsst_file_sensor_task = OmegaFileSensor(
        # File sensor derived from base sensor operator
        task_id='ccpsst_file_sensor_task',
        filepath='{{ ti.xcom_pull(key="source_dir") }}',
        filepattern='{{ ti.xcom_pull(key="file_pattern") }}',
        mode='reschedule',
        poke_interval=60,
        retries=0,
        # soft_fail is set to True so that we do not get a DAG failure if there are no files there
        soft_fail=True
    )

    ccpsst_pre_ingestion_task = BashOperator(
        task_id='ccpsst_pre_ingestion_task',
        bash_command='export PATH={{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin:$PATH && ' +
                     'export PYTHONPATH="{{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin/python3.10:{{ ti.xcom_pull(key="python_path") }}:' +
                     '{{ ti.xcom_pull(key="etl_framework_egg") }}";' +
                     'python3.10 {{ ti.xcom_pull(key="pre_ingest_python_file") }} ' +
                     '--input-file {{ ti.xcom_pull(key="source_dir") }}/{{ ti.xcom_pull(key="file_name") }} ' +
                     '--xml-output-path {{ ti.xcom_pull(key="ccpsst_xml_etl_path") }} ' +
                     '--xml-hdfs-path {{ ti.xcom_pull(key="hdfs_xml_dir") }} ' +
                     '--manifest-output-path {{ ti.xcom_pull(key="ccpsst_manifest_etl_path") }} ' +
                     '--manifest-hdfs-path {{ ti.xcom_pull(key="hdfs_manifest_dir") }} ' +
                     '--json-config {{ ti.xcom_pull(key="config_json_file") }} ' +
                     '--sender-email {{ ti.xcom_pull(key="sender") }} ' +
                     '--recipient-email {{ ti.xcom_pull(key="recipients") }} ' +
                     '--log-location {{ ti.xcom_pull(key="local_log_path") }} ' +
                     '--env {{ ti.xcom_pull(key="env_name") }} '
    )

    ccpsst_file_ingestion_task = BashOperator(
        task_id='ccpsst_file_ingestion_task',
        bash_command='export PLUGINS="{{ ti.xcom_pull(key="plugins_path") }}"; ' +
                     'export PATH={{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin:$PATH:' +
                     'export PYTHONPATH="{{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin/python3.10:$PLUGINS"; ' +
                     'python3.10 $PLUGINS/filesystem/ingestion.py ' +
                     '{{ ti.xcom_pull(key="source_dir") }} {{ ti.xcom_pull(key="destination_dir") }} ' +
                     '{{ ti.xcom_pull(key="file_name") }} '
    )

    ccpsst_check_ingestion_task = BashOperator(
        task_id='ccpsst_check_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is because it ensures the file is moved out of the landing zone folder and into archive or failed.
        trigger_rule=TriggerRule.NONE_SKIPPED,
        # Task is just checking file has been ingested, and failure means it hasn't been, so it should not retry.
        retries=0,
        bash_command='export PLUGINS="{{ ti.xcom_pull(key="plugins_path") }}"; ' +
                     'export PATH={{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin:$PATH:' +
                     'export PYTHONPATH="{{ ti.xcom_pull(key="python_venv_path") }}/python_3_10/bin/python3.10:$PLUGINS"; ' +
                     'python3.10 $PLUGINS/filesystem/check_ingestion.py ' +
                     '{{ ti.xcom_pull(key="source_dir") }} {{ ti.xcom_pull(key="destination_dir") }} ' +
                     '{{ ti.xcom_pull(key="file_name") }} '
    )

    # If a file has been sensed and ingested trigger the etl_pipeline dag passing in file name and directory
    ccpsst_trigger_post_ingest_task = TriggerDagRunOperator(
        task_id="ccpsst_trigger_post_ingest_task",
        trigger_rule=TriggerRule.ALL_SUCCESS,
        trigger_dag_id="ccpsst_etl_load_and_replicate_v3",
        conf={'file_name': '{{ ti.xcom_pull(key="file_name") }}'},
        # Don't wait for the file processing to complete, move straight onto re-trigger this DAG and sense files
        wait_for_completion=False
    )

    # Re-trigger this DAG so it continues sensing files
    ccpsst_trigger_file_sensor_ingestion_task = TriggerDagRunOperator(
        task_id='ccpsst_trigger_file_sensor_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is so that the file sensor will start sensing files again
        trigger_rule=TriggerRule.NONE_SKIPPED,
        trigger_dag_id='ccpsst_file_sensor_ingestion_v3')

ccpsst_variable_setup_task >> ccpsst_file_sensor_task >> ccpsst_pre_ingestion_task >> ccpsst_file_ingestion_task >> \
ccpsst_check_ingestion_task >> ccpsst_trigger_post_ingest_task >> ccpsst_trigger_file_sensor_ingestion_task
