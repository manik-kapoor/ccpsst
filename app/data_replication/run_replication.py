import os
import sys

import logging
from datetime import datetime
from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.constants.date_formats import DATE_FILENAME_FORMAT
from etl_framework.common.constants.operators import BLANK_STRING
from etl_framework.common.data_access import utils_hdfs as hdfs
from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table, get_table_partitions, \
    write_dataframe_to_hive_table
from etl_framework.common.utils.app_logger import initialize_logging
from etl_framework.common.utils.context import initialize_hive_warehouse_session
from etl_framework.common.utils.master_ingestion_log import MilStageName, MasterIngestionLogTable, MilStageStatus, \
    MilStageMessage
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs
from etl_framework.common.utils.util_functions import is_email_valid
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty, is_dataframe_empty
from pyspark import Row
from pyspark.sql import functions as F

from app.common.constants.constants import PROJECT_NAME, CCPSST_DATASET, DATA_REPLICATION, \
    LQ_DATASET_NAME, READY_TO_REPLICATE, DATASET_NOT_AVAILABLE, RUNNING
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.data_replication import DataReplicator
from app.common.utils.master_ingestion_log_utils import update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename, list_hdfs_files_absolute_path, \
    rename_hdfs_file, file_exists
from app.consume_zone import liquidity_tables_list, credit_tables_list
from app.refined_zone import reporting_header_table_lq, reporting_header_table_cr


def describe_environments(args):
    log.info(CCP_SST)
    log.info("app_name:                                                     %s" % args.app_name)
    log.info("environment:                                                  %s" % args.environment)
    log.info("logs_hdfs_path:                                               %s" % args.logs_hdfs_path)
    log.info("sender_email:                                                 %s" % args.sender_email)
    log.info("recipient_email:                                              %s" % args.recipient_email)
    log.info("gov_database:                                                 %s" % args.gov_database)
    log.info("mil_table_name:                                               %s" % args.mil_table_name)
    log.info("cz_database:                                                  %s" % args.cz_database)
    log.info("xml_hdfs_path:                                                %s" % args.xml_hdfs_path)


def run_dr(hws, environment, xml_file, dataset_name, partition_list, cz_database, ref_mil_database,
           mil_table, df, sender, recipient, send):
    """
    Data Replication process to check if there is a Consume zone success entry in MIL table for given values of ccp_lei,
    reference and version. If yes, proceed further with DR process else exit with email notification.
    @param hws: Hive warehouse session
    @param environment: Running environment
    @param xml_file: input xml hdfs file
    @param dataset_name : dataset name
    @param partition_list : partition to replicate for
    @param send: Flag to control email notification
    @param recipient: Recipient email addresses
    @param sender: Sender email addresses
    @param mil_table: master ingestion log table
    @param df: MIL dataframe
    @param ref_mil_database: Governance DB
    @param cz_database: Consume zone DB
    """

    log.info(
        "There is Consume zone success entry available in MIL table for given values of ccp_lei, reference "
        "and version.")
    log.info("Staring Data Replication, calling constructor")
    replicator = DataReplicator(environment, hws)
    tables_list = liquidity_tables_list if dataset_name == LQ_DATASET_NAME else credit_tables_list
    reporting_header_table = reporting_header_table_lq if dataset_name == LQ_DATASET_NAME \
        else reporting_header_table_cr

    for table in tables_list:
        if table == reporting_header_table:
            replicator.create_table_replication(cz_database + "." + table, BLANK_STRING)
        else:
            replicator.create_table_replication(cz_database + "." + table, partition_list)

    log.info("calling process_outstanding_replications method")
    partition_values = str(partition_list).replace("[Row(","").replace(")]","").replace(" ","")
    success = replicator.process_outstanding_replications(dataset=CCPSST_DATASET, partition_values=partition_values)

    if success:
        log.info("Data replication has been completed.")

        mil_df = update_mil(df, MilStageName.DATA_REPLICATION, MilStageMessage.DATA_REPLICATION_SUCCESS,
                            MilStageStatus.SUCCESS)

        write_dataframe_to_hive_table(mil_df, ref_mil_database, mil_table, HIVE_APPEND,
                                      partitions=get_table_partitions(hws, ref_mil_database, mil_table))
        log.info("Data Replication success entry has inserted in Master Ingestion Log")
        remove_file_from_hdfs(xml_file + RUNNING)
        log.info('Finished Data Replication process, Sending Success mail.')
        exit_with_ccpsst_notification(
            message='Data Replication process has Successfully completed.',
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=DATA_REPLICATION, zip_file_name=partition_list,
            xml_file_name=xml_file.split('/')[-1], send_email=send, success=True
        )
    else:
        log.error(
            'Data Replication process has failed. Please check individual emails sent for each table progress.')
        mil_df = update_mil(df, MilStageName.CONSUME, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_mil_database, mil_table, HIVE_APPEND,
                                      partitions=get_table_partitions(hws, ref_mil_database, mil_table))
        rename_hdfs_file(xml_file + RUNNING, xml_file + READY_TO_REPLICATE)
        log.info("Data Replication failure entry has inserted in Master Ingestion Log, exiting the process")
        exit_with_ccpsst_notification(
            message='Data Replication has failed. Please check individual emails sent for each table progress.',
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=DATA_REPLICATION, zip_file_name=partition_list,
            xml_file_name=xml_file.split('/')[-1], send_email=send
        )


def run(hws, arguments):
    """
    Data Replication process for given set of input partition data.
    :param hws: Hive warehouse session
    :param arguments: Application arguments
    """
    log.info("Starting Data Replication")
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    list_files = list_hdfs_files_absolute_path(arguments.xml_hdfs_path + '/*/*/*' + READY_TO_REPLICATE)
    list_files_running = list_hdfs_files_absolute_path(arguments.xml_hdfs_path + '/*/*/*' + RUNNING)

    if (len(list_files) > 0) & (len(list_files_running) == 0):
        for files in list_files:
            log.info("Validating xml file - " + files + " for Data Replication ")
            file_ready_to_replicate = files.split('/')[-1]
            file_name = file_ready_to_replicate.replace(READY_TO_REPLICATE, '')
            ccp_from_filename_dict = extract_ccp_identity_from_filename(file_name)
            ccp_lei = ccp_from_filename_dict['CCP_LEI']
            dataset_name = ccp_from_filename_dict['DATASET_NAME']
            reference = ccp_from_filename_dict['REFERENCE']
            version = ccp_from_filename_dict['VERSION']

            log.info(
                "Checking if there is a Consume zone success entry in MIL table for given values of ccp_lei, reference "
                "and version")
            df_stages = read_dataframe_from_hive_table(hws, arguments.gov_database, arguments.mil_table_name).filter(
                (F.col(MasterIngestionLogTable.DATASET_NAME) == dataset_name) &
                (F.col(MasterIngestionLogTable.REFERENCE) == reference) &
                (F.col(MasterIngestionLogTable.PROJECT_NAME) == PROJECT_NAME) &
                (F.col(MasterIngestionLogTable.STAGE_STATUS) == MilStageStatus.SUCCESS) &
                (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(1) == ccp_lei) &
                (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(5) == 'V' + str(version))
            )

            df_current_stage = df_stages.filter(
                (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.DATA_REPLICATION)
            )

            partition_list = [Row(ccp_lei=ccp_lei, reference=reference, version=version)]

            if is_dataframe_non_empty(df_current_stage):
                log.warn("Master Ingestion table already has Data Replication success entry for given partition. "
                         "Removing the file from xml folder")
                remove_file_from_hdfs(files)
                exit_with_ccpsst_notification(
                    message='Master Ingestion table already has Data Replication success entry for given partition.',
                    sender=arguments.sender_email, recipient=arguments.recipient_email, env=arguments.environment,
                    dataset_name=dataset_name, stage=DATA_REPLICATION, zip_file_name=partition_list,
                    xml_file_name=file_name, send_email=send
                )
                continue

            df = df_stages.filter(
                (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.CONSUME)
            )

            if is_dataframe_empty(df):
                exit_with_ccpsst_notification(
                    message='Data Replication process has not started for this file.'
                            ' As there is no Consume Zone success entry for given partition in Master ingestion table',
                    sender=arguments.sender_email, recipient=arguments.recipient_email, env=arguments.environment,
                    dataset_name=dataset_name, stage=DATA_REPLICATION, zip_file_name=partition_list,
                    xml_file_name=file_name, send_email=send
                )
                continue

            log.info("Changing ready to replicate file to running state")
            ready_to_replicate_file_absolute_path = list_hdfs_files_absolute_path(arguments.xml_hdfs_path + '/*/*/' +
                                                                                  file_ready_to_replicate)[0]
            if file_exists(files):
                if not file_exists(ready_to_replicate_file_absolute_path.replace(READY_TO_REPLICATE, RUNNING)):
                    rename_hdfs_file(ready_to_replicate_file_absolute_path,
                                     ready_to_replicate_file_absolute_path.replace(READY_TO_REPLICATE, RUNNING))
                    run_dr(
                        hws=hws,
                        environment=arguments.environment,
                        xml_file=files.replace(READY_TO_REPLICATE, ''),
                        dataset_name=dataset_name,
                        partition_list=partition_list,
                        cz_database=arguments.cz_database,
                        ref_mil_database=arguments.gov_database,
                        mil_table=arguments.mil_table_name,
                        df=df,
                        sender=arguments.sender_email,
                        recipient=arguments.recipient_email,
                        send=send)
            else:
                exit_with_ccpsst_notification(
                    message='There is no file to replicate at xml hdfs path, '
                            'it has been picked up by other process to replicate',
                    sender=arguments.sender_email, recipient=arguments.recipient_email, env=arguments.environment,
                    dataset_name=DATASET_NOT_AVAILABLE, stage=DATA_REPLICATION, zip_file_name=None,
                    xml_file_name=None, send_email=send
                )
    else:
        exit_with_ccpsst_notification(
            message='There is no file to replicate at xml hdfs path or already a replication process running on',
            sender=arguments.sender_email, recipient=arguments.recipient_email, env=arguments.environment,
            dataset_name=DATASET_NOT_AVAILABLE, stage=DATA_REPLICATION, zip_file_name=None,
            xml_file_name=None, send_email=send
        )

    log_filename = '_'.join([sc.applicationId, start_time])
    os.rename(os.path.join(arguments.local_log_path, start_time), log_filename)
    hdfs.put_file(os.path.join(arguments.local_log_path, log_filename), arguments.logs_hdfs_path, remove_local=True)


if __name__ == '__main__':
    from app.data_replication.arguments import get_options
    from app import CCP_SST

    args = get_options(args=sys.argv)
    start_time = datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    state_logger, log = initialize_logging(args.app_name, args.local_log_path, log_filename=start_time,
                                           log_level=logging.INFO)
    describe_environments(args=args)
    hws = initialize_hive_warehouse_session(args)
    sc = hws.session().sparkContext
    run(hws=hws, arguments=args)

    sys.exit()
