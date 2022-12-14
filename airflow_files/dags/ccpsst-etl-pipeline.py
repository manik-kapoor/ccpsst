from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from airflow.models import Variable
from json import loads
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

# Extract config values from database for the appropriate environment (See Airflow UI > Variables)
# Get the Environment this DAG is running in.  To override this set the env in the DAG, e.g. env = 'DEV'
env = Variable.get("BOE_DAG_ENV")
lz_env = Variable.get("BOE_DAG_ENV_LZ")
cluster_server_prefix = Variable.get("BOE_CLUSTER_SERVER_PREFIX")
# Get the relevant tech support distribution list for the appropriate environment. To override this set the env in the DAG, e.g. tech_email = 'xxxx@bankofengland.co.uk'
tech_email = Variable.get("BOE_TECH_EMAIL")

# Method below uses a single config file for all environments, replacing the placeholders with appropriate environment
boe_ccpsst_etl_pipeline_config = Variable.get("BOE_CCPSST_ETL_PIPELINE_CONFIG", deserialize_json=False)
boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[env_name]', env)
boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[lz_env_name]', lz_env)
boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[tech_email]', tech_email)
boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[cluster_server_prefix]', cluster_server_prefix)
BOE_CCPSST_ETL_PIPELINE = loads(boe_ccpsst_etl_pipeline_config)

boe_ccpsst_data_replication_config = Variable.get("BOE_CCPSST_DATA_REPLICATION_CONFIG", deserialize_json=False)
boe_ccpsst_data_replication_config = boe_ccpsst_data_replication_config.replace('[env_name]', env)
BOE_CCPSST_DATA_REPLICATION = loads(boe_ccpsst_data_replication_config)

with DAG(dag_id='ccpsst_etl_pipeline',
         default_args=default_args,
         schedule_interval=None,
         catchup=False,
         max_active_runs=1,
         concurrency=1,
         tags=['ccpsst','file_sensor']) as dag:

    ccpsst_file_sensor_task = OmegaFileSensor(
        # File sensor derived from base sensor operator
        task_id='ccpsst_file_sensor_task',
        filepath=BOE_CCPSST_ETL_PIPELINE["source_dir"],
        filepattern=BOE_CCPSST_ETL_PIPELINE["file_pattern"],
        mode='reschedule',
        poke_interval=60,
        # NOTE: polling must stop before the next DAG run otherwise have multiple file sensors running.  Since the DAG
        # runs every 10 minutes we stop polling (timeout) after 9 minutes
        retries=0,
        # soft_fail is set to True so that we do not get a DAG failure if there are no files there
        soft_fail=True
    )

    ccpsst_pre_ingestion_task = BashOperator(
        task_id='ccpsst_pre_ingestion_task',
        # Runs using python 2.7 system env
        bash_command='export PYTHONPATH="$PYTHONPATH:/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; /bin/python ' +
                     '{{ params.pre_ingest_python_file }} ' +
                     '--input-file ' +
                     '{{ params.source_dir }}{{ ti.xcom_pull(task_ids="ccpsst_file_sensor_task", key="file_name") }} ' +
                     '--xml-output-path {{ params.ccpsst_xml_etl_path }} ' +
                     '--xml-hdfs-path {{ params.hdfs_xml_dir }} ' +
                     '--manifest-output-path {{ params.ccpsst_manifest_etl_path }} ' +
                     '--manifest-hdfs-path {{ params.hdfs_manifest_dir }} ' +
                     '--json-config {{ params.config_json_file }} ' +
                     '--sender-email {{ params.sender }} ' +
                     '--recipient-email {{ params.recipients }} ' +
                     '--log-location {{ params.local_log_path }} ' +
                     '--env {{ params.env_name }}',
        params={'env_name': BOE_CCPSST_ETL_PIPELINE["env_name"],
                'local_log_path': BOE_CCPSST_ETL_PIPELINE["local_log_path"],
                'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
                'config_json_file': BOE_CCPSST_ETL_PIPELINE["config_json_file"],
                'pre_ingest_python_file': BOE_CCPSST_ETL_PIPELINE["pre_ingest_python_file"],
                'ccpsst_xml_etl_path': BOE_CCPSST_ETL_PIPELINE["ccpsst_xml_etl_path"],
                'ccpsst_manifest_etl_path': BOE_CCPSST_ETL_PIPELINE["ccpsst_manifest_etl_path"],
                'sender': BOE_CCPSST_ETL_PIPELINE["sender"],
                'recipients': BOE_CCPSST_ETL_PIPELINE["recipients"],
                'pythonpath': BOE_CCPSST_ETL_PIPELINE["pythonpath"],
                'hdfs_xml_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_xml_dir"],
                'hdfs_manifest_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_manifest_dir"],
                'etl_framework_egg': BOE_CCPSST_ETL_PIPELINE["etl_framework_egg"]
                }
    )

    ccpsst_file_ingestion_task = BashOperator(
        task_id='ccpsst_file_ingestion_task',
        bash_command='export PLUGINS="{{ params.plugins_path }}"; ' +
                     'export PYTHONPATH="$PYTHONPATH:/bin/python/:$PLUGINS"; ' +
                     '/bin/python $PLUGINS/filesystem/ingestion.py ' +
                     '"{{ params.source_dir }}" "{{ params.destination_dir }}" ' +
                     '"{{ ti.xcom_pull(task_ids="ccpsst_file_sensor_task", key="file_name") }}"',
        params={'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
                'destination_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"],
                'plugins_path': BOE_CCPSST_ETL_PIPELINE["plugins_path"]}
        )

    ccpsst_check_ingestion_task = BashOperator(
        task_id='ccpsst_check_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is because it ensures the file is moved out of the landing zone folder and into archive or failed.
        trigger_rule=TriggerRule.NONE_SKIPPED,
        # Task is just checking file has been ingested, and failure means it hasn't been so it should not retry.
        retries=0,
        bash_command='export PLUGINS="{{ params.plugins_path }}"; ' +
                     'export PYTHONPATH="$PYTHONPATH:/bin/python/:$PLUGINS"; ' +
                     '/bin/python $PLUGINS/filesystem/check_ingestion.py ' +
                     '"{{ params.source_dir }}" "{{ params.destination_dir }}" ' +
                     '"{{ ti.xcom_pull(task_ids="ccpsst_file_sensor_task", key="file_name") }}"',
        params={'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
                'destination_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"],
                'plugins_path': BOE_CCPSST_ETL_PIPELINE["plugins_path"]}
        )

    ccpsst_post_ingestion_task = BashOperator(
        task_id='ccpsst_post_ingestion_task',
        trigger_rule=TriggerRule.ALL_SUCCESS,
        # Runs using python 2.7 system env
        bash_command='export PYTHONPATH="$PYTHONPATH:/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; export HDP_VERSION="3.1.4.0-315";PYSPARK_DRIVER_PYTHON=python2 ' +
                     'PYSPARK_PYTHON=python2 spark-submit --master yarn --deploy-mode cluster ' +
                     '--name {{ params.app_name }} {{ params.spark_files }} --archives {{params.spark_archives}} ' +
                     '--py-files {{ params.spark_py_files }},{{ params.etl_framework_egg }} ' +
                     '--jars {{ params.spark_jars }} ' +
                     '{{ params.spark_options }} ' +
                     '{{ params.spark_jdbc_conf }} ' +
                     '{{ params.etl_pipeline_python_file }} ' +
                     '--app-name {{ params.app_name }} ' +
                     '--environment {{ params.env_name }} ' +
                     '--input-file-name ' +
                     '{{ ti.xcom_pull(task_ids="ccpsst_file_sensor_task", key="file_name") }} ' +
                     '--xml-hdfs-path {{ params.hdfs_xml_dir }} ' +
                     '--logs-hdfs-path {{ params.hdfs_log_dir }} ' +
                     '--manifest-hdfs-path {{ params.hdfs_manifest_dir }} ' +
                     '--sender-email {{ params.sender }} ' +
                     '--recipient-email {{params.recipients}} ' +
                     '--ingestion-id {{ run_id }} ' +
                     '--sz-database {{ params.sz_database }} ' +
                     '--rz-database {{ params.rz_database }} ' +
                     '--gov-database {{ params.gov_database }} ' +
                     '--mil-table-name {{ params.mil_table_name }} ' +
                     '--ref-database {{ params.ref_database }} ' +
                     '--country-table {{ params.country_table }} ' +
                     '--currency-table {{ params.currency_table }} ' +
                     '--fx-rates-table {{ params.fx_rates_table }} ' +
                     '--party-table {{ params.party_table }} ' +
                     '--ccp-database {{ params.ccp_database }} ' +
                     '--ccp-table {{ params.ccp_table }} ' +
                     '--cz-database {{ params.cz_database }}',
        params={'app_name': BOE_CCPSST_ETL_PIPELINE["app_name"],
                'env_name': BOE_CCPSST_ETL_PIPELINE["env_name"],
                'etl_pipeline_python_file': BOE_CCPSST_ETL_PIPELINE["etl_pipeline_python_file"],
                'sender': BOE_CCPSST_ETL_PIPELINE["sender"],
                'recipients': BOE_CCPSST_ETL_PIPELINE["recipients"],
                'pythonpath': BOE_CCPSST_ETL_PIPELINE["pythonpath"],
                'hdfs_xml_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_xml_dir"],
                'hdfs_log_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_log_dir"],
                'hdfs_manifest_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_manifest_dir"],
                'sz_database': BOE_CCPSST_ETL_PIPELINE["sz_database"],
                'rz_database': BOE_CCPSST_ETL_PIPELINE["rz_database"],
                'cz_database': BOE_CCPSST_ETL_PIPELINE["cz_database"],
                'gov_database': BOE_CCPSST_ETL_PIPELINE["gov_database"],
                'mil_table_name': BOE_CCPSST_ETL_PIPELINE["mil_table_name"],
                'ref_database': BOE_CCPSST_ETL_PIPELINE["ref_database"],
                'party_table': BOE_CCPSST_ETL_PIPELINE["party_table"],
                'country_table': BOE_CCPSST_ETL_PIPELINE["country_table"],
                'currency_table': BOE_CCPSST_ETL_PIPELINE["currency_table"],
                'fx_rates_table': BOE_CCPSST_ETL_PIPELINE["fx_rates_table"],
                'ccp_database': BOE_CCPSST_ETL_PIPELINE["ccp_database"],
                'ccp_table': BOE_CCPSST_ETL_PIPELINE["ccp_table"],
                'etl_framework_egg': BOE_CCPSST_ETL_PIPELINE["etl_framework_egg"],
                'spark_options': BOE_CCPSST_ETL_PIPELINE["spark_options"],
                'spark_archives': BOE_CCPSST_ETL_PIPELINE["spark_archives"],
                'spark_files': BOE_CCPSST_ETL_PIPELINE["spark_files"],
                'spark_jars': BOE_CCPSST_ETL_PIPELINE["spark_jars"],
                'spark_jdbc_conf': BOE_CCPSST_ETL_PIPELINE["spark_jdbc_conf"],
                'spark_py_files': BOE_CCPSST_ETL_PIPELINE["spark_py_files"]
                }
    )

    ccpsst_etl_rr_data_replication_task = BashOperator(
        task_id='ccpsst_etl_rr_data_replication_task',
        # Runs using python 2.7 system env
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
        params = {'app_name': BOE_CCPSST_DATA_REPLICATION["app_name"],
                  'env_name': BOE_CCPSST_ETL_PIPELINE["env_name"],
                  'data_replication_python_file': BOE_CCPSST_DATA_REPLICATION["data_replication_python_file"],
                  'sender': BOE_CCPSST_ETL_PIPELINE["sender"],
                  'recipients': BOE_CCPSST_ETL_PIPELINE["recipients"],
                  'pythonpath': BOE_CCPSST_ETL_PIPELINE["pythonpath"],
                  'hdfs_xml_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_xml_dir"],
                  'hdfs_log_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_log_dir"],
                  'gov_database': BOE_CCPSST_ETL_PIPELINE["gov_database"],
                  'local_log_path': BOE_CCPSST_ETL_PIPELINE["local_log_path"],
                  'mil_table_name': BOE_CCPSST_ETL_PIPELINE["mil_table_name"],
                  'cz_database': BOE_CCPSST_ETL_PIPELINE["cz_database"],
                  'etl_framework_egg': BOE_CCPSST_ETL_PIPELINE["etl_framework_egg"],
                  'spark_options': BOE_CCPSST_DATA_REPLICATION["spark_options"],
                  'spark_files': BOE_CCPSST_ETL_PIPELINE["spark_files"],
                  'spark_jars': BOE_CCPSST_ETL_PIPELINE["spark_jars"],
                  'spark_jdbc_conf': BOE_CCPSST_ETL_PIPELINE["spark_jdbc_conf"],
                  'spark_py_files': BOE_CCPSST_ETL_PIPELINE["spark_py_files"]
                  }
    )

     # Re-trigger this DAG so it continues sensing files
    ccpsst_trigger_file_sensor_ingestion_task = TriggerDagRunOperator(
        task_id='ccpsst_trigger_file_sensor_ingestion_task',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is so that the file sensor will start sensing files again
        trigger_rule=TriggerRule.NONE_SKIPPED,
        trigger_dag_id='ccpsst_etl_pipeline')

ccpsst_file_sensor_task >> ccpsst_pre_ingestion_task >> ccpsst_file_ingestion_task >> \
    ccpsst_check_ingestion_task >> ccpsst_post_ingestion_task >> ccpsst_etl_rr_data_replication_task >> \
    ccpsst_trigger_file_sensor_ingestion_task
