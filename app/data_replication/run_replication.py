import logging
import os
import sys
from datetime import datetime

from pyspark.sql import functions as F

from etl_framework.common.constants.date_formats import DATE_FILENAME_FORMAT
from etl_framework.common.data_access import utils_hdfs as hdfs
from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table
from etl_framework.common.utils.app_logger import initialize_logging
from etl_framework.common.utils.context import initialize_hive_warehouse_session
from etl_framework.common.utils.master_ingestion_log import MilStageName, MasterIngestionLogTable
from etl_framework.common.utils.util_functions import is_email_valid

from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log
from app.common.utils.util_functions import extract_ccp_identity_from_filename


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


def run_dr(hws, environment, dataset, reference, ref_mil_database, mil_table, sender, recipient, send):
    df = read_dataframe_from_hive_table(hws, ref_mil_database, mil_table).filter(
        (F.col(MasterIngestionLogTable.DATASET_NAME) == dataset) &
        (F.col(MasterIngestionLogTable.REFERENCE) == reference) &
        (F.col(MasterIngestionLogTable.PROJECT_NAME) == 'CCP-SST') &
        (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.CONSUME) &
        (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.CONSUME)
    )

    mil_df = get_master_ingestion_log(hws, ref_mil_database, mil_table, input_file_name, MilStageName.CONSUME,
                                      MilStageName.REFINED, sender, recipient,
                                      send, zip_file_name, environment)
    ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)


def run(hws, arguments):
    """
    Main ETL pipeline for each of the ETL Layers
    :param hive_context: HiveContext
    :param arguments: Application arguments
    """
    log.info("Starting Data Replication")
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    run_dr(
        hws=hws,
        environment=arguments.environment,
        ref_mil_database=arguments.ref_database,
        mil_table=arguments.mil_table_name,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        send=send)

    log_filename = '_'.join([xml_file_name, sc.applicationId, start_time])
    os.rename(os.path.join(arguments.local_log_path, start_time), log_filename)
    hdfs.put_file(os.path.join(arguments.local_log_path, log_filename), arguments.logs_hdfs_path, remove_local=True)


if __name__ == '__main__':
    from app.data_replication.arguments import get_options
    from app import CCP_SST

    args = get_options(args=sys.argv)
    start_time = datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    initialize_logging(args.app_name, args.local_log_path, log_filename=start_time, log_level=logging.INFO)
    log = logging.getLogger('Execution')
    describe_environments(args=args)
    hws = initialize_hive_warehouse_session(args)
    sc = hws.session().sparkContext
    run(hws=hws, arguments=args)

    sys.exit()
