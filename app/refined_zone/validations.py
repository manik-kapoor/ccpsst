import logging

from app.common.constants.constants import HIVE_APPEND
from app.common.data_access.utils_hive import get_table_partitions

from app.common.data_access.utils_hive import write_dataframe_to_hive_table
from app.common.utils.error_handler import exit_with_notification
from app.common.utils.master_ingestion_log_utils import update_mil
from app.common.utils.master_ingestion_log import MilStageStatus, MilStageName, MilStageMessage
from app.common.utils.utils_spark import compare_row_count
from app.constants.messages import EmailMessage as msg
from app.common.utils.ccpsst_email_builder import *
from app.common.constants.constants import REFINED_ZONE


def check_dataframe_count(hc, sz_df, rz_df, table_name, mil_df, ref_database, mil_table_name,
                          sender_email, recipient_email, input_file_name, send, environment, dataset, zip_file_name):
    """
        Compares the row count of input dataframes and exits the programm if the count does not match
        :param hc : HiveContext
        :param sz_df : Structured zone dataframe to compare
        :param rz_df : Refined zone dataframe to compare
        :param table_name : Name of the table
        :param mil_df: Master ingestion log dataframe
        :param ref_database: Reference database
        :param mil_table_name: Master ingestion log table
        :param sender_email : Sender email address
        :param recipient_email : Recipient email addresses
        :param input_file_name : input file name
        :param send : Signifies if the emails are valid
        :param environment: Environment
        :param dataset: Dataset
        :param zip_file_name: Zip File Name
        :return: exit process if SZ and RZ counts doesn't matches, otherwise pass
        """
    log = logging.getLogger('CCPSST - RefinedZone - Validations')
    if not compare_row_count(sz_df, rz_df):
        log.info("Structured Zone count for " + table_name + " = " + str(sz_df.count()))
        log.info("Refined Zone count for " + table_name + " = " + str(rz_df.count()))
        mil_df = update_mil(mil_df, MilStageName.REFINED, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Refined zone failure entry has inserted in Master Ingestion Log, exiting the process")
        message = build_email_message(dataset, zip_file_name, msg.NO_MATCHING_COUNT, input_file_name)
        subject = build_email_subject(environment, dataset, REFINED_ZONE)
        exit_with_notification(message, sender_email, recipient_email, subject, send)
