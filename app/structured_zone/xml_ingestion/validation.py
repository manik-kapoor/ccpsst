import logging

from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table
from etl_framework.common.utils.utils_spark import is_dataframe_empty, is_dataframe_non_empty
from pyspark.sql import functions as F

from app.common.constants.constants import LQ_DATASET_NAME, CR_DATASET_NAME, STRUCTURED_ZONE
from app.common.utils.ccpsst_email_builder import *
from app.common.utils.util_functions import get_last_available_date
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable
from app.refined_zone.tables.enrichment.party import PartyTable as P_TBL
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as TBL
from app.structured_zone.xml_ingestion.constants.error_message import ExceptionMessage as MSG
from app.structured_zone.xml_ingestion.tables import lq_reporting_header_table, cr_reporting_header_table

log = logging.getLogger('Execution')


def is_lei_missing(rh_df, party_df):
    """
    Function to check if the party reference data contains the reporting header LEI for the same date.

    To avoid an unnecessary join and since the reporting header dataframe will always be a dataframe with 1 row,
    instead of joining it with the party data we filter the party dataframe with the values from the reporting header.
    :param rh_df: Reporting header dataframe
    :param party_df: Party dataframe
    :return: True if there is no matching data for the Reporting Header LEI, False otherwise
    """
    #log.info("Checking missing LEI")
    header_data = rh_df.first()
    #log.info(" Header data is - "+ header_data)
    #log.info("RH df is -" + rh_df.collect())

    lei = header_data[TBL.CCP_LEI]
    #log.info("LEI is - " + lei)

    reporting_start = header_data[TBL.REPORTING_PERIOD_START]
    #log.info("Reporting Start date " + reporting_start)
    df = party_df.filter((F.to_date(P_TBL.LOADTIME_TIMESTAMP) == reporting_start) & (F.col(P_TBL.LEI) == lei))
    party_df = party_df.filter(F.to_date(P_TBL.LOADTIME_TIMESTAMP) < reporting_start)

    if is_dataframe_empty(df) and is_dataframe_non_empty(party_df):
        last_available_date = get_last_available_date(party_df, P_TBL.LOADTIME_TIMESTAMP)
        #log.info("Last Available date in party table is " + last_available_date)
        df = party_df.filter((F.to_date(P_TBL.LOADTIME_TIMESTAMP) == last_available_date) & (F.col(P_TBL.LEI) == lei))

    return df.rdd.isEmpty()


def check_duplicate_submission(hc, database_name, submission_file_name, sender_email, recipient_email,
                               send, ccp_from_filename_dict, zip_file_name, environment):
    """
    Function to check if the current submission file is already ingested in structured zone. Checks whether the
    submission already exists in the header table,
    based on the CCP_LEI, REFERENCE and VERSION.

    If a matching record is found, it sends an email notification informing that the submission already exists and
    then stops the execution of the current pipeline
    :param hc: Hive context
    :param database_name: structured zone database name
    :param submission_file_name: Name of the current submission file under processing
    :param sender_email: sender's email address
    :param recipient_email: recipient's email address
    :param send: Send email if True
    :param ccp_from_filename_dict: Dictionary with the ccp values from the XML file name
    :param zip_file_name: Zip file name
    :param environment: Environment
    :return:
    """

    if ccp_from_filename_dict['DATASET_NAME'] == LQ_DATASET_NAME:
        rh_df = read_dataframe_from_hive_table(hc, database_name, lq_reporting_header_table)
    elif ccp_from_filename_dict['DATASET_NAME'] == CR_DATASET_NAME:
        rh_df = read_dataframe_from_hive_table(hc, database_name, cr_reporting_header_table)
    else:
        exit_with_ccpsst_notification(
            message=submission_file_name + MSG.DATASET_NAME_INVALID,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=ccp_from_filename_dict['DATASET_NAME'], stage=STRUCTURED_ZONE, zip_file_name=zip_file_name,
            xml_file_name=submission_file_name, send_email=send
        )

    rh_df = rh_df.filter((F.col(LqReportingHeaderTable.CCP_LEI) == ccp_from_filename_dict['CCP_LEI']) &
                         (F.col(LqReportingHeaderTable.REFERENCE) == ccp_from_filename_dict['REFERENCE']) &
                         (F.col(LqReportingHeaderTable.VERSION) == ccp_from_filename_dict['VERSION']))

    if rh_df.count() > 0:
        exit_with_ccpsst_notification(
            message=submission_file_name + MSG.DUPLICATE_SUBMISSION,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=ccp_from_filename_dict['DATASET_NAME'], stage=STRUCTURED_ZONE, zip_file_name=zip_file_name,
            xml_file_name=submission_file_name, send_email=send
        )
