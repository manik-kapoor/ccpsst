import logging

from pyspark.sql import functions as F
from app.common.constants.constants import HIVE_APPEND
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.utils_spark import is_dataframe_non_empty, reorder_columns_according_to_table
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable
from app.common.utils.master_ingestion_log import MilStageStatus, MilStageName, MilStageMessage

from app.common.utils.error_handler import exit_with_notification
from app.constants.messages import EmailMessage as msg
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.common.constants.logging_constants import ZoneHeaders
from app.common.data_access.utils_hive import get_table_partitions
from app.common.data_access.utils_hive import get_table_name, write_dataframe_to_hive_table
from app.common.data_access.utils_hive import read_dataframe_from_hive_table
from app.consume_zone import tables_list
from app.consume_zone.constants.error_message import ExceptionMessage as MSG
from app.common.utils.ccpsst_email_builder import *
from app.common.constants.constants import CONZUME_ZONE

log = logging.getLogger('Execution')


def describe_environments(args):
    log.info(ZoneHeaders.CONSUME_ZONE)
    log.info("app_name:                                                 %s" % args.app_name)
    log.info("rz_database:                                              %s" % args.rz_database)
    log.info("cz_database:                                              %s" % args.cz_database)
    log.info("ref_database:                                             %s" % args.ref_database)
    log.info("mil_table_name:                                           %s" % args.mil_table_name)
    log.info("input_file_name:                                          %s" % args.input_file_name)
    log.info("sender_email:                                             %s" % args.sender_email)
    log.info("recipient_email:                                          %s" % args.recipient_email)


def read_refined_tables(hc, rz_database, cz_database, input_file_name, tables, read_cached_version=False):
    """
    Method to read Refined zone tables , filter data on the basis of file name and check the columns matching
    with consume zone table schema.
    :param hc : HiveContext
    :param rz_database: refined zone database
    :param cz_database: Consume Zone database
    :param input_file_name: input file name
    :param tables: List of all tables
    :param read_cached_version: read cached refined table
    :return List of dataframes and table name
    """
    dfs = []
    ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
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
            log.info(MSG.SKIP_TABLE_CONSUME + table)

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
    ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
    dataset = ccp_from_filename_dict['DATASET_NAME']

    try:
        dfs = read_refined_tables(hc, rz_database, cz_database, input_file_name, tables_list, read_cached_version=True)
        for df, table in dfs:
            write_dataframe_to_hive_table(df, cz_database, table, HIVE_APPEND,
                                          partitions=get_table_partitions(hc, cz_database, table))

        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HIVE_SUCCESS, MilStageStatus.SUCCESS)

        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Consume zone success entry has inserted in Master Ingestion Log")
        log.info('Finished Consume Zone pipeline, Sending Success mail.')
        message = build_email_message(dataset, zip_file_name, MilStageName.CONSUME + msg.INGESTION_SUCCESS,
                                      input_file_name)
        subject = build_email_subject(environment, dataset, CONZUME_ZONE)
        exit_with_notification(message, sender_email, recipient_email.split(',')[0], subject, send, True)
    except Exception as e:
        log.error(MilStageName.CONSUME + msg.INGESTION_FAILED + str(e))
        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Consume zone failure entry has inserted in Master Ingestion Log, exiting the process")
        message = build_email_message(dataset, zip_file_name, MilStageName.CONSUME + msg.INGESTION_FAILED,
                                      input_file_name)
        subject = build_email_subject(environment, dataset, CONZUME_ZONE)
        exit_with_notification(message, sender_email, recipient_email, subject, send)
