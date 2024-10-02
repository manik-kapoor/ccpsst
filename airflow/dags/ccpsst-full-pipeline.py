from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from operators.file_sensor import OmegaFileSensor
from airflow.utils.trigger_rule import TriggerRule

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
    import uuid

    # Extract config values from database for the appropriate environment (See Airflow UI > Variables)
    # Get the Environment this DAG is running in.  To override this set the env in the DAG, e.g. env = 'DEV'
    env = Variable.get("BOE_DAG_ENV")
    lz_env = Variable.get("BOE_DAG_ENV_LZ")
    cluster_server_prefix = Variable.get("BOE_CLUSTER_SERVER_PREFIX")

    # Get the relevant tech support distribution list for the appropriate environment.
    # To override this set the env in the DAG, e.g. tech_email = 'xxxx@bankofengland.co.uk'
    tech_email = Variable.get("BOE_TECH_EMAIL")

    # Method below uses a single config file for all environments, replacing the [env_name] with appropriate environment
    boe_ccpsst_etl_pipeline_config = Variable.get("BOE_CCPSST_ETL_PIPELINE_CONFIG", deserialize_json=False)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[env_name]', env)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[lz_env_name]', lz_env)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[tech_email]', tech_email)
    boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[cluster_server_prefix]', cluster_server_prefix)
    BOE_CCPSST_ETL_PIPELINE = loads(boe_ccpsst_etl_pipeline_config)

    boe_ccpsst_data_replication_config = Variable.get("BOE_CCPSST_DATA_REPLICATION_CONFIG", deserialize_json=False)
    boe_ccpsst_data_replication_config = boe_ccpsst_data_replication_config.replace('[env_name]', env)
    BOE_CCPSST_DATA_REPLICATION = loads(boe_ccpsst_data_replication_config)

    # GENERAL CONFIG
    ti.xcom_push(key='cz_database', value=BOE_CCPSST_ETL_PIPELINE["cz_database"])
    ti.xcom_push(key='destination_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"])
    ti.xcom_push(key='env_name', value=BOE_CCPSST_ETL_PIPELINE["env_name"])
    ti.xcom_push(key='etl_framework_egg', value=BOE_CCPSST_ETL_PIPELINE["etl_framework_egg"])
    ti.xcom_push(key='gov_database', value=BOE_CCPSST_ETL_PIPELINE["gov_database"])
    ti.xcom_push(key='hdfs_log_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_log_dir"])
    ti.xcom_push(key='hdfs_manifest_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_manifest_dir"])
    ti.xcom_push(key='hdfs_xml_dir', value=BOE_CCPSST_ETL_PIPELINE["hdfs_xml_dir"])
    ti.xcom_push(key='local_log_path', value=BOE_CCPSST_ETL_PIPELINE["local_log_path"])
    ti.xcom_push(key='mil_table_name', value=BOE_CCPSST_ETL_PIPELINE["mil_table_name"])
    ti.xcom_push(key='plugins_path', value=BOE_CCPSST_ETL_PIPELINE["plugins_path"])
    ti.xcom_push(key='pythonpath', value=BOE_CCPSST_ETL_PIPELINE["pythonpath"])
    ti.xcom_push(key='recipients', value=BOE_CCPSST_ETL_PIPELINE["recipients"])
    ti.xcom_push(key='sender', value=BOE_CCPSST_ETL_PIPELINE["sender"])
    ti.xcom_push(key='source_dir', value=BOE_CCPSST_ETL_PIPELINE["source_dir"])
    ti.xcom_push(key='spark_files', value=BOE_CCPSST_ETL_PIPELINE["spark_files"])
    ti.xcom_push(key='spark_jars', value=BOE_CCPSST_ETL_PIPELINE["spark_jars"])
    ti.xcom_push(key='spark_jdbc_conf', value=BOE_CCPSST_ETL_PIPELINE["spark_jdbc_conf"])
    ti.xcom_push(key='spark_py_files', value=BOE_CCPSST_ETL_PIPELINE["spark_py_files"])

    # PRE INGESTION CONFIG
    ti.xcom_push(key='ccpsst_manifest_etl_path', value=BOE_CCPSST_ETL_PIPELINE["ccpsst_manifest_etl_path"])
    ti.xcom_push(key='ccpsst_xml_etl_path', value=BOE_CCPSST_ETL_PIPELINE["ccpsst_xml_etl_path"])
    ti.xcom_push(key='config_json_file', value=BOE_CCPSST_ETL_PIPELINE["config_json_file"])
    ti.xcom_push(key='file_pattern', value=BOE_CCPSST_ETL_PIPELINE["file_pattern"])
    ti.xcom_push(key='pre_ingest_python_file', value=BOE_CCPSST_ETL_PIPELINE["pre_ingest_python_file"])
    
    # ETL PIPELINE CONFIG
    ti.xcom_push(key='etl_app_name', value=BOE_CCPSST_ETL_PIPELINE["app_name"])
    ti.xcom_push(key='ccp_database', value=BOE_CCPSST_ETL_PIPELINE["ccp_database"])
    ti.xcom_push(key='ccp_table', value=BOE_CCPSST_ETL_PIPELINE["ccp_table"])
    ti.xcom_push(key='country_table', value=BOE_CCPSST_ETL_PIPELINE["country_table"])
    ti.xcom_push(key='currency_table', value=BOE_CCPSST_ETL_PIPELINE["currency_table"])
    ti.xcom_push(key='etl_pipeline_python_file', value=BOE_CCPSST_ETL_PIPELINE["etl_pipeline_python_file"])
    ti.xcom_push(key='fx_rates_table', value=BOE_CCPSST_ETL_PIPELINE["fx_rates_table"])
    ti.xcom_push(key='party_table', value=BOE_CCPSST_ETL_PIPELINE["party_table"])
    ti.xcom_push(key='ref_database', value=BOE_CCPSST_ETL_PIPELINE["ref_database"])
    ti.xcom_push(key='rz_database', value=BOE_CCPSST_ETL_PIPELINE["rz_database"])
    ti.xcom_push(key='spark_archives', value=BOE_CCPSST_ETL_PIPELINE["spark_archives"])
    ti.xcom_push(key='spark_options', value=BOE_CCPSST_ETL_PIPELINE["spark_options"])
    ti.xcom_push(key='sz_database', value=BOE_CCPSST_ETL_PIPELINE["sz_database"])

    # REPLICATION CONFIG
    ti.xcom_push(key='repl_app_name', value=BOE_CCPSST_DATA_REPLICATION["app_name"])
    ti.xcom_push(key='data_replication_python_file', value=BOE_CCPSST_DATA_REPLICATION["data_replication_python_file"])
    ti.xcom_push(key='spark_options', value=BOE_CCPSST_DATA_REPLICATION["spark_options"])


with DAG(dag_id='ccpsst_full_pipeline',
         default_args=default_args,
         schedule_interval=None,
         catchup=False,
         max_active_runs=1,
         concurrency=1,
         tags=['ccpsst','file_sensor']) as dag:
    
    ccpsst_variable_setup_task = PythonOperator(
    task_id='ccp_variable_setup_task',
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
        bash_command='export PATH=/opt/zaloni/python_37/bin:$PATH && ' +
                     'export PYTHONPATH="/opt/zaloni/python_37/bin/python3.7:{{ ti.xcom_pull(key="pythonpath") }}:' +
                     '{{ ti.xcom_pull(key="etl_framework_full_path") }}";' +
                     'python3.7 {{ ti.xcom_pull(key="pre_ingest_python_file") }} ' +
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
                     'export PATH=/opt/zaloni/python_37/bin:$PATH:' +
                     'export PYTHONPATH="/opt/zaloni/python_37/bin/python3.7:$PLUGINS"; ' +
                     'python3.7 $PLUGINS/filesystem/ingestion.py ' +
                     '{{ ti.xcom_pull(key="source_dir") }} {{ ti.xcom_pull(key="destination_dir") }} ' +
                     '{{ ti.xcom_pull(key="file_name") }} '
    )

    ccpsst_check_ingestion_task = BashOperator(
        task_id='ccpsst_check_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is because it ensures the file is moved out of the landing zone folder and into archive or failed.
        trigger_rule=TriggerRule.NONE_SKIPPED,
        # Task is just checking file has been ingested, and failure means it hasn't been so it should not retry.
        retries=0,
        bash_command='export PLUGINS="{{ ti.xcom_pull(key="plugins_path") }}"; ' +
                     'export PATH=/opt/zaloni/python_37/bin:$PATH:' +
                     'export PYTHONPATH="/opt/zaloni/python_37/bin/python3.7:$PLUGINS"; ' +
                     'python3.7 $PLUGINS/filesystem/check_ingestion.py ' +
                     '{{ ti.xcom_pull(key="source_dir") }} {{ ti.xcom_pull(key="destination_dir") }} ' +
                     '{{ ti.xcom_pull(key="file_name") }} '
    )

    ccpsst_post_ingestion_task = BashOperator(
        task_id='ccpsst_post_ingestion_task',
        trigger_rule=TriggerRule.ALL_SUCCESS,
        bash_command='export PYTHONPATH="$PYTHONPATH:/bin/python/:{{ ti.xcom_pull(key="pythonpath") }}:' +
                     '{{ ti.xcom_pull(key="etl_framework_egg") }}"; ' +
                     'PYSPARK_PYTHON=./environment/bin/python spark-submit --master yarn --deploy-mode cluster ' +
                     '--archives {{ ti.xcom_pull(key="spark_archives") }} ' +
                     '--name {{ ti.xcom_pull(key="etl_app_name") }} ' +
                     '--py-files {{ ti.xcom_pull(key="spark_py_files") }},{{ ti.xcom_pull(key="etl_framework_egg") }} ' +
                     '--jars {{ ti.xcom_pull(key="spark_jars") }} ' +
                     '{{ ti.xcom_pull(key="spark_options") }} {{ ti.xcom_pull(key="spark_jdbc_conf") }} ' +
                     '{{ ti.xcom_pull(key="etl_pipeline_python_file") }} ' +
                     '--app-name {{ ti.xcom_pull(key="etl_app_name") }} ' +
                     '--environment {{ ti.xcom_pull(key="env_name") }} ' +
                     '--input-file-name {{ ti.xcom_pull(key="file_name") }} ' +
                     '--xml-hdfs-path {{ ti.xcom_pull(key="hdfs_xml_dir") }} ' +
                     '--logs-hdfs-path {{ ti.xcom_pull(key="hdfs_log_dir") }} ' +
                     '--manifest-hdfs-path {{ ti.xcom_pull(key="hdfs_manifest_dir") }} ' +
                     '--sender-email {{ ti.xcom_pull(key="sender") }} ' +
                     '--recipient-email {{ ti.xcom_pull(key="recipients") }} ' +
                     '--ingestion-id {{ ti.xcom_pull(key="run_id") }} ' +
                     '--sz-database {{ ti.xcom_pull(key="sz_database") }} ' +
                     '--rz-database {{ ti.xcom_pull(key="rz_database") }} ' +
                     '--gov-database {{ ti.xcom_pull(key="gov_database") }} ' +
                     '--mil-table-name {{ ti.xcom_pull(key="mil_table_name") }} ' +
                     '--ref-database {{ ti.xcom_pull(key="ref_database") }} ' +
                     '--country-table {{ ti.xcom_pull(key="country_table") }} ' +
                     '--currency-table {{ ti.xcom_pull(key="currency_table") }} ' +
                     '--fx-rates-table {{ ti.xcom_pull(key="fx_rates_table") }} ' +
                     '--party-table {{ ti.xcom_pull(key="party_table") }} ' +
                     '--ccp-database {{ ti.xcom_pull(key="ccp_database") }} ' +
                     '--ccp-table {{ ti.xcom_pull(key="ccp_table") }} ' +
                     '--cz-database {{ ti.xcom_pull(key="cz_database") }} '

                     # '--name {{ params.app_name }} {{ params.spark_files }}
                     # '--jars {{ params. }} ' +
                     # '{{ params. }} ' +
    )

    ccpsst_etl_rr_data_replication_task = BashOperator(
        task_id='ccpsst_etl_rr_data_replication_task',
        bash_command='export PYTHONPATH="$PYTHONPATH:/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; export HDP_VERSION="3.1.4.0-315";PYSPARK_DRIVER_PYTHON=python2 ' +
                     'PYSPARK_PYTHON=python2 spark-submit --master yarn --deploy-mode client ' +
                     '--name {{ params.app_name }} {{ params.spark_files }} ' +
                     '--py-files {{ params.spark_py_files }},{{ params.etl_framework_egg }} ' +
                     '--jars {{ params.spark_jars }} ' +
                     '{{ params.spark_options }} ' +
                     '{{ params.spark_jdbc_conf }} ' +
                     '{{ params.data_replication_python_file }} ' +
                     '--app-name {{ params.app_name }} ' +
                     '--xml-hdfs-path {{ params.hdfs_xml_dir }} ' +
                     '--sender-email {{ params.sender }} ' +
                     '--recipient-email {{ params.recipients }} ' +
                     '--logs-hdfs-path {{ params.hdfs_log_dir }} ' +
                     '--gov-database {{ params.gov_database }} ' +
                     '--mil-table-name {{ params.mil_table_name }} ' +
                     '--cz-database {{ params.cz_database }} ' +
                     '--local-log-path {{ params.local_log_path }} ' +
                     '--environment {{ params.env_name }}',


     # Re-trigger this DAG so it continues sensing files
    ccpsst_trigger_file_sensor_ingestion_task = TriggerDagRunOperator(
        task_id='ccpsst_trigger_file_sensor_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is so that the file sensor will start sensing files again
        trigger_rule=TriggerRule.NONE_SKIPPED,
        trigger_dag_id='ccpsst_etl_pipeline')

ccpsst_file_sensor_task >> ccpsst_pre_ingestion_task >> ccpsst_file_ingestion_task >> ccpsst_check_ingestion_task >> \
ccpsst_post_ingestion_task >> ccpsst_etl_rr_data_replication_task >> \
ccpsst_trigger_file_sensor_ingestion_task