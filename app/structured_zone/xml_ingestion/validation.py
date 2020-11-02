import re

from pyspark.sql import functions as F

from app.common.data_access.utils_hive import read_dataframe_from_hive_table
from app.common.utils.error_handler import exit_with_notification
from app.common.constants import regex_constants as regex
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable
from app.refined_zone.tables.party import PartyTable as P_TBL
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as TBL
from app.structured_zone.xml_ingestion.constants.error_message import ExceptionMessage as MSG


def is_lei_missing(rh_df, party_df):
    """
    Function to check if the party reference data contains the reporting header LEI for the same date.

    To avoid an unnecessary join and since the reporting header dataframe will always be a dataframe with 1 row,
    instead of joining it with the party data we filter the party dataframe with the values from the reporting header.
    :param rh_df: Reporting header dataframe
    :param party_df: Party dataframe
    :return: True if there is no matching data for the Reporting Header LEI, False otherwise
    """
    header_data = rh_df.first()
    lei = header_data[TBL.CCP_LEI]
    reporting_start = header_data[TBL.REPORTING_PERIOD_START]
    df = party_df.filter((F.to_date(P_TBL.LOADTIME_TIMESTAMP) == reporting_start) & (F.col(P_TBL.LEI) == lei))

    return df.rdd.isEmpty()


def check_duplicate_submission(hc, database_name, rh_table_name, submission_file_name, sender_email, recipient_email,
                               send):
    """
    Function to check if the current submission file is already ingested in structured zone. Checks whether the
    submission already exists in the header table,
    based on the CCP_LEI, REFERENCE and VERSION.

    If a matching record is found, it sends an email notification informing that the submission already exists and
    then stops the execution of the current pipeline
    :param hc: Hive context
    :param database_name: structured zone database name
    :param rh_table_name: structured zone reporting header table name
    :param submission_file_name: Name of the current submission file under processing
    :param sender_email: sender's email address
    :param recipient_email: recipient's email address
    :param send: Send email if True
    :return:
    """
    ccp_from_filename_dict = extract_ccp_identity_from_filename(submission_file_name)
    rh_df = read_dataframe_from_hive_table(hc, database_name, rh_table_name, columns=None)
    rh_df = rh_df.filter((F.col(LqReportingHeaderTable.CCP_LEI) == ccp_from_filename_dict['CCP_LEI']) &
                         (F.col(LqReportingHeaderTable.REFERENCE) == ccp_from_filename_dict['REFERENCE']) &
                         (F.col(LqReportingHeaderTable.VERSION) == ccp_from_filename_dict['VERSION']))
    if rh_df.count() > 0:
        exit_with_notification(submission_file_name + MSG.DUPLICATE_SUBMISSION, sender_email, recipient_email,
                               submission_file_name, send)


def extract_ccp_identity_from_filename(submission_file_name):
    """
    :param submission_file_name: Name of the current submission file under processing
    :return: ccp_from_filename_dict, Dictionary of values to uniquely identify a CCP
    """
    ccp_from_filename_dict = {
        'CCP_LEI': re.search(regex.CCPLEI_REGEX, submission_file_name).groups()[0],
        'REFERENCE': re.findall(regex.REFERENCE_REGEX, submission_file_name)[0],
        'VERSION': int(re.search(regex.VERSION_REGEX, submission_file_name).groups()[0])
    }

    return ccp_from_filename_dict
