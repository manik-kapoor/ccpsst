from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from airflow.models import Variable
from json import loads
from operators.file_sensor import OmegaFileSensor
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2021, 5, 2),
    'provide_context': True,
    'retries': 2,
    'retry_delay': timedelta(seconds=30)
}

# Extract config values from database for the appropriate environment (See Airflow UI > Variables)
# Get the Environment this DAG is running in.  To override this set the env in the DAG, e.g. env = 'DEV'
env = Variable.get("BOE_DAG_ENV")

# Method below uses a single config file for all environments, replacing the [env_name] with appropriate environment
boe_ccpsst_etl_pipeline_config = Variable.get("BOE_CCPSST_ETL_PIPELINE_CONFIG", deserialize_json=False)
boe_ccpsst_etl_pipeline_config = boe_ccpsst_etl_pipeline_config.replace('[env_name]', env)
BOE_CCPSST_ETL_PIPELINE = loads(boe_ccpsst_etl_pipeline_config)

with DAG(dag_id='ccpsst_etl_pipeline',
         default_args=default_args,
         schedule_interval="0/10 * * * *",
         catchup=False,
         max_active_runs=1,
         concurrency=1) as dag:

    file_sensor_task = OmegaFileSensor(
        # File sensor derived from base sensor operator
        task_id='ccpsst_file_sensor',
        filepath=BOE_CCPSST_ETL_PIPELINE["source_dir"],
        filepattern=BOE_CCPSST_ETL_PIPELINE["file_pattern"],
        mode='reschedule',
        poke_interval=60,
        # NOTE: polling must stop before the next DAG run otherwise have multiple file sensors running.  Since the DAG
        # runs every 10 minutes we stop polling (timeout) after 9 minutes
        timeout=9*60,
        retries=0,
        # soft_fail is set to True so that we do not get a DAG failure if there are no files there
        soft_fail=True
    )

    pre_ingestion_task = BashOperator(
        task_id='ccpsst_pre_ingestion',
        # Runs using python 2.7 system env
        bash_command='export PYTHONPATH="$PYTHONPATH:/opt/miniconda2/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; /opt/miniconda2/bin/python ' +
                     '{{ params.pre_ingest_python_file }} ' +
                     '--input-file ' +
                     '{{ params.source_dir }}{{ ti.xcom_pull(task_ids="ccpsst_file_sensor", key="file_name") }} ' +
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

    file_ingestion_task = BashOperator(
        task_id='ccpsst_ingest_file',
        bash_command='export AIRFLOW_HOME="/etc/airflow/";export PYTHONPATH="$PYTHONPATH:/opt/miniconda2/bin/python/:' +
                     '$AIRFLOW_HOME/plugins"; /opt/miniconda2/bin/python /data/airflow/dags/scripts/ingestion.py ' +
                     '"{{ params.source_dir }}" "{{ params.destination_dir }}" ' +
                     '"{{ ti.xcom_pull(task_ids="ccpsst_file_sensor", key="file_name") }}"',
        params={'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
                'destination_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"]}
        )

    check_ingestion_task = BashOperator(
        task_id='ccpsst_check_ingestion',
        # This task should be called when ingestion has completed, if it has succeeded or failed but not skipped.
        # This is because it ensures the file is moved out of the landing zone folder and into archive or failed.
        trigger_rule=TriggerRule.NONE_SKIPPED,
        # Task is just checking file has been ingested, and failure means it hasn't been so it should not retry.
        retries=0,
        bash_command='export AIRFLOW_HOME="/etc/airflow/";export PYTHONPATH="$PYTHONPATH:/opt/miniconda2/bin/python/:' +
                     '$AIRFLOW_HOME/plugins"; /opt/miniconda2/bin/python /data/airflow/dags/scripts/check_ingestion.py ' +
                     '"{{ params.source_dir }}" "{{ params.destination_dir }}" ' +
                     '"{{ ti.xcom_pull(task_ids="ccpsst_file_sensor", key="file_name") }}"',
        params={'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
                'destination_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_raw_dir"]}
        )

    post_ingestion_task = BashOperator(
        task_id='ccpsst_post_ingestion',
        trigger_rule=TriggerRule.ALL_SUCCESS,
        # Runs using python 2.7 system env
        bash_command='export PYTHONPATH="$PYTHONPATH:/opt/miniconda2/bin/python/:{{ params.pythonpath }}:' +
                     '{{ params.etl_framework_egg }}"; export HDP_VERSION="3.1.4.0-315";PYSPARK_DRIVER_PYTHON=python2 ' +
                     'PYSPARK_PYTHON=python2 spark-submit --master yarn --deploy-mode cluster ' +
                     '{{ params.spark_options }} ' +
                     '{{ params.etl_pipeline_python_file }} ' +
                     '--app-name {{ params.app_name }} ' +
                     '--environment {{ params.env_name }} ' +
                     '--input-file-name ' +
                     '{{ ti.xcom_pull(task_ids="ccpsst_file_sensor", key="file_name") }} ' +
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
                'spark_options': BOE_CCPSST_ETL_PIPELINE["spark_options"]
                }
    )

    # Data Replication not working on VM6, so will need to wait until on cluster
    # trigger_data_replication_task = TriggerDagRunOperator(
    #     task_id="md_btl_trigger_data_replication",
    #     trigger_dag_id="md_data_replication",
    #     conf={'base_dataset': 'btl',
    #           'input_file': '{{ params.source_dir }}/{{ ti.xcom_pull(task_ids="md_btl_file_sensor", key="file_name") }}',
    #           'hdfs_log_dir': '{{ params.hdfs_log_dir }}'},
    #     params={'source_dir': BOE_CCPSST_ETL_PIPELINE["source_dir"],
    #             'hdfs_log_dir': BOE_CCPSST_ETL_PIPELINE["hdfs_log_dir"],
    #             }
    # )

file_sensor_task >> pre_ingestion_task >> file_ingestion_task >> check_ingestion_task >> post_ingestion_task #>> trigger_data_replication_task