import logging

from pyspark.sql import functions as F

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import get_table_name, write_dataframe_to_hive_table, \
    get_table_partitions, read_dataframe_from_hive_table
from etl_framework.common.utils.master_ingestion_log import MilStageStatus, MilStageName, MilStageMessage
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty, reorder_columns_according_to_table
from etl_framework.common.constants.messages import EmailMessage as msg

from app.common.utils.data_replication import DataReplicator
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable
from app.consume_zone import credit_tables_list, liquidity_tables_list
from app.consume_zone.constants.error_message import ExceptionMessage as mssg
from app.common.utils.ccpsst_email_builder import *
from app.common.constants.constants import CONZUME_ZONE, LQ_DATASET_NAME, CCPSST_DATASET, DATA_REPLICATION

log = logging.getLogger('Execution')
partitions_value = []


def read_refined_tables(hc, rz_database, cz_database, tables, ccp_from_filename_dict, read_cached_version=False):
    """
    Method to read Refined zone tables , filter data on the basis of file name and check the columns matching
    with consume zone table schema.
    :param hc : HiveContext
    :param rz_database: refined zone database
    :param cz_database: Consume Zone database
    :param tables: List of all tables
    :param ccp_from_filename_dict : Dict has ccp info extracted from filename
    :param read_cached_version: read cached refined table
    :return List of dataframes and table name
    """
    dfs = []
    for table in tables:
        log.info('Starting Consume Zone pipeline for table ' + table)
        df = read_dataframe_from_hive_table(hc, rz_database, table, read_cached_version=read_cached_version)
        df = df.filter((F.col(LqReportingHeaderTable.CCP_LEI) == ccp_from_filename_dict['CCP_LEI']) &
                       (F.col(LqReportingHeaderTable.REFERENCE) == ccp_from_filename_dict['REFERENCE']) &
                       (F.col(LqReportingHeaderTable.VERSION) == ccp_from_filename_dict['VERSION']))
        df.cache()
        if is_dataframe_non_empty(df):
            df = reorder_columns_according_to_table(hc, df, get_table_name(cz_database, table))
            log.info("Column matching between Refined and Consume zone has validated for table -" + table)
            dfs.append((df, table))
        else:
            log.info(mssg.SKIP_TABLE_CONSUME + table)

    return dfs


def run_consume(hc, rz_database, cz_database, ref_database, mil_table_name, input_file_name, sender_email,
                recipient_email, send, environment, zip_file_name):
    """
    ETL process to Transfer data from Refined zone to Consume zone for each of the submission tables and the
    reporting header table.
    The pipeline should be interrupted when there is no entry of success refined zone completion available in master
    ingestion log.
    Notification will be send to user in case of success/failure of pipeline.
    :param hc : HiveContext
    :param rz_database: refined zone database
    :param cz_database: Consume Zone database
    :param ref_database: reference database
    :param mil_table_name: master ingestion log table
    :param input_file_name: input file name
    :param sender_email: Sender email address
    :param recipient_email: Recipient email addresses
    :param send: Flag to control email notification
    :param environment: Environment
    :param zip_file_name: Zip File name
    """
    log.info('Starting Consume Zone ETL Pipeline')

    mil_df = get_master_ingestion_log(hc, ref_database, mil_table_name, input_file_name, MilStageName.CONSUME,
                                      MilStageName.REFINED, sender_email, recipient_email,
                                      send, zip_file_name, environment)

    try:
        ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
        dataset_name = ccp_from_filename_dict['DATASET_NAME']
        tables_list = liquidity_tables_list if dataset_name == LQ_DATASET_NAME else credit_tables_list
        dfs = read_refined_tables(hc, rz_database, cz_database, tables_list, ccp_from_filename_dict,
                                  read_cached_version=True)

        for df, table in dfs:
            partitions = get_table_partitions(hc, cz_database, table)
            write_dataframe_to_hive_table(df, cz_database, table, HIVE_APPEND,
                                          partitions=partitions)
            partitions_value.append((cz_database + "." + table, df.select(*partitions).distinct().collect()))

        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HIVE_SUCCESS, MilStageStatus.SUCCESS)

        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Consume zone success entry has inserted in Master Ingestion Log")
        log.info('Finished Consume Zone pipeline, Sending Success mail.')

        exit_with_ccpsst_notification(
            message=MilStageName.CONSUME + msg.INGESTION_SUCCESS,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=CONZUME_ZONE, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send, success=True
        )

    except Exception as e:
        log.error(MilStageName.CONSUME + msg.INGESTION_FAILED + str(e))
        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Consume zone failure entry has inserted in Master Ingestion Log, exiting the process")
        exit_with_ccpsst_notification(
            message=MilStageName.CONSUME + msg.INGESTION_FAILED,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=CONZUME_ZONE, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )

    log.info("Processing outstanding data replications for all tables")
    try:
        replicator = DataReplicator(environment, hc)
        log.info('Starting Data Replication process')
        for table, partitions in partitions_value:
            replicator.create_table_replication(table, partitions)

        replicator.process_outstanding_replications(CCPSST_DATASET)
        log.info("Replication completed")
    except Exception as ex:
        log.error("Data Replication has failed")
        exit_with_ccpsst_notification(
            message='Data Replication process has Failed, Please have a look in logs',
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=DATA_REPLICATION, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )
