import os
import sys

import logging
from datetime import datetime
from etl_framework.common.constants.date_formats import DATE_FILENAME_FORMAT
from etl_framework.common.constants.operators import BLANK_STRING
from etl_framework.common.data_access import utils_hdfs as hdfs
from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table
from etl_framework.common.utils.app_logger import initialize_logging
from etl_framework.common.utils.context import initialize_hive_warehouse_session
from etl_framework.common.utils.master_ingestion_log import MilStageName, MasterIngestionLogTable, MilStageStatus
from etl_framework.common.utils.util_functions import is_email_valid
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty
from pyspark import Row
from pyspark.sql import functions as F

from app.common.constants.constants import PROJECT_NAME, EMAIL_LQ_DATASET_NAME, CCPSST_DATASET, DATA_REPLICATION, \
    LQ_DATASET_NAME, CR_DATASET_NAME
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.data_replication import DataReplicator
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
    log.info("ccp_lei:                                                      %s" % args.ccp_lei)
    log.info("reference:                                                    %s" % args.reference)
    log.info("version:                                                      %s" % args.version)
    log.info("dataset:                                                      %s" % args.dataset)


def run_dr(hws, environment, dataset, ccp_lei, reference, version, cz_database, ref_mil_database, mil_table, sender,
           recipient, send):
    """
    Data Replication process to check if there is a Consume zone success entry in MIL table for given values of ccp_lei,
    reference and version. If yes, proceed further with DR process else exit with email notification.
    @param hws: Hive warehouse session
    @param environment: Running environment
    @param dataset: Dataset to run for
    @param ccp_lei: input ccp_lei
    @param version: input version no
    @param reference: input reference
    @param send: Flag to control email notification
    @param recipient: Recipient email addresses
    @param sender: Sender email addresses
    @param mil_table: master ingestion log table
    @param ref_mil_database: Governance DB
    @param cz_database: Consume zone DB
    """
    log.info("Checking if there is a Consume zone success entry in MIL table for given values of ccp_lei, reference "
             "and version")
    dataset_name = LQ_DATASET_NAME if dataset.upper() == EMAIL_LQ_DATASET_NAME else CR_DATASET_NAME
    df = read_dataframe_from_hive_table(hws, ref_mil_database, mil_table).filter(
        (F.col(MasterIngestionLogTable.DATASET_NAME) == dataset_name) &
        (F.col(MasterIngestionLogTable.REFERENCE) == reference) &
        (F.col(MasterIngestionLogTable.PROJECT_NAME) == PROJECT_NAME) &
        (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.CONSUME) &
        (F.col(MasterIngestionLogTable.STAGE_STATUS) == MilStageStatus.SUCCESS) &
        (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(1) == ccp_lei) &
        (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(5) == 'V' + version)
    )

    partition_list = [Row(ccp_lei=ccp_lei, reference=reference, version=version)]

    if is_dataframe_non_empty(df):
        log.info("There is Consume zone success entry available in MIL table for given values of ccp_lei, reference "
                 "and version.")
        log.info("Staring Data Replication, calling constructor")
        replicator = DataReplicator(environment, hws)
        tables_list = liquidity_tables_list if dataset.upper() == EMAIL_LQ_DATASET_NAME else credit_tables_list
        reporting_header_table = reporting_header_table_lq if dataset.upper() == EMAIL_LQ_DATASET_NAME \
            else reporting_header_table_cr

        for table in tables_list:
            if table == reporting_header_table:
                replicator.create_table_replication(cz_database + "." + table, BLANK_STRING)
            else:
                replicator.create_table_replication(cz_database + "." + table, partition_list)

        log.info("calling process_outstanding_replications method")
        replicator.process_outstanding_replications(CCPSST_DATASET)
        log.info("Data replication done.")
        exit_with_ccpsst_notification(
            message='Data Replication process has Successfully executed.',
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset, stage=DATA_REPLICATION, zip_file_name=partition_list,
            xml_file_name=None, send_email=send
        )
    else:
        exit_with_ccpsst_notification(
            message='Data Replication process has not started.',
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset, stage=DATA_REPLICATION, zip_file_name=partition_list,
            xml_file_name=None, send_email=send
        )


def run(hws, arguments):
    """
    Data Replication process for given set of input partition data.
    :param hws: Hive warehouse session
    :param arguments: Application arguments
    """
    log.info("Starting Data Replication")
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    run_dr(
        hws=hws,
        environment=arguments.environment,
        dataset=arguments.dataset,
        ccp_lei=arguments.ccp_lei,
        reference=arguments.reference,
        version=arguments.version,
        cz_database=arguments.cz_database,
        ref_mil_database=arguments.gov_database,
        mil_table=arguments.mil_table_name,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        send=send)

    log_filename = '_'.join([sc.applicationId, start_time])
    os.rename(os.path.join(arguments.local_log_path, start_time), log_filename)
    hdfs.put_file(os.path.join(arguments.local_log_path, log_filename), arguments.logs_hdfs_path, remove_local=True)


if __name__ == '__main__':
    from app.data_replication.arguments import get_options
    from app import CCP_SST

    args = get_options(args=sys.argv)
    start_time = datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    state_logger, log = initialize_logging(args.app_name, args.local_log_path, log_filename=start_time, log_level=logging.INFO)
    describe_environments(args=args)
    hws = initialize_hive_warehouse_session(args)
    sc = hws.session().sparkContext
    run(hws=hws, arguments=args)

    sys.exit()
