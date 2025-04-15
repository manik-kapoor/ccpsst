import logging
from datetime import datetime

from etl_framework.common.constants.messages import EmailMessage as msg
from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table
from etl_framework.common.utils import master_ingestion_log as mil
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable, MilStageStatus
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty
from pyspark.sql import functions as F

from app.common.constants.constants import PROJECT_NAME
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.util_functions import extract_ccp_identity_from_filename

log = logging.getLogger("Master Ingestion Log functions")


def update_mil(df, stage_name, stage_message, stage_status):
    """
    Helper function to update master ingestion log dataframe for consume zone with success/failure values
    :param df: dataframe to update
    :param stage_name: stage name
    :param stage_message: stage message
    :param stage_status: stage status
    :return: updated dataframe
    """
    df = df.withColumn(MasterIngestionLogTable.STAGE_NAME, F.lit(stage_name))
    df = df.withColumn(MasterIngestionLogTable.STAGE_MESSAGE, F.lit(stage_message))
    df = df.withColumn(MasterIngestionLogTable.STAGE_TIMESTAMP, F.lit(datetime.now()))
    df = df.withColumn(MasterIngestionLogTable.STAGE_STATUS, F.lit(stage_status))
    return df


def get_master_ingestion_log(hc, ref_database, table, input_file_name, current_stage, earlier_stage, sender_email,
                             recipient_email, send, zip_file_name, environment):
    """
    Get success refined zone entry from master ingestion log table, otherwise process will get failed and notification
    will be sent to users.
    :param hc: HiveContext
    :param ref_database: Reference database
    :param table: master ingestion log table
    :param input_file_name: input file name
    :param current_stage : current stage name
    :param earlier_stage : earlier stage name
    :param sender_email: Sender email address
    :param recipient_email: recipient email addresses
    :param send : if mail addresses are valid
    :param zip_file_name: Zip file name for the email notification
    :param environment: Environment for the email notification
    :return master ingetsion log dataframe with filtered data
    """
    ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
    dataset_name = ccp_from_filename_dict['DATASET_NAME']
    df = read_dataframe_from_hive_table(hc, ref_database, table).filter(
        (F.col(MasterIngestionLogTable.PROJECT_NAME) == PROJECT_NAME) &
        (F.col(MasterIngestionLogTable.DATASET_NAME) == dataset_name))

    df_current_stage = df.filter(
        (F.col(MasterIngestionLogTable.DATA_FILE_NAME) == input_file_name) & (
                F.col(MasterIngestionLogTable.STAGE_STATUS) == MilStageStatus.SUCCESS) & (
                F.col(MasterIngestionLogTable.STAGE_NAME) == current_stage)
    )

    if is_dataframe_non_empty(df_current_stage):
        log.warning(current_stage + msg.SUCCESS_ALREADY_MIL)
        exit_with_ccpsst_notification(
            message=current_stage + msg.SUCCESS_ALREADY_MIL,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=current_stage, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )

    df_earlier_stage = df.filter(
        (F.col(MasterIngestionLogTable.DATA_FILE_NAME) == input_file_name) & (
                F.col(MasterIngestionLogTable.STAGE_STATUS) == MilStageStatus.SUCCESS) & (
                F.col(MasterIngestionLogTable.STAGE_NAME) == earlier_stage)
    )
    if is_dataframe_non_empty(df_earlier_stage):
        log.info(earlier_stage + msg.SUCCESS_EARLY_STAGE_MIL)
        return df_earlier_stage
    else:
        log.error(earlier_stage + msg.NO_SUCCESS_EARLY_STAGE_MIL)
        exit_with_ccpsst_notification(
            message=earlier_stage + msg.NO_SUCCESS_EARLY_STAGE_MIL,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=current_stage, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )


def generate_mil_fxd_fields_manifest(ingestion_id, manifest_file_dict, manifest_file_name, file_name):
    """
     Helper function to gets a dictionary of valid fixed field values for use in master ingestion log

    :param ingestion_id: Bedrock ingestion ID
    :param manifest_file_dict: Dictionary of required tags from the manifest file
    :param manifest_file_name: Manifest file name
    :param file_name: name of the file under processing
    :return: field_values_dict dictionary containing fixed field values required for master ingestion log
    """
    field_values_dict = mil.get_static_fields_dict()
    if manifest_file_dict is not None:
        field_values_dict['ingestion_id'] = ingestion_id
        field_values_dict['entity_id'] = manifest_file_dict['entity_id']
        field_values_dict['entity_name'] = manifest_file_dict['entity_name']
        field_values_dict['entity_reference'] = manifest_file_dict['entity_reference']
        field_values_dict['submission_date_time'] = datetime.strptime(
            manifest_file_dict['submissionpack_submissiondatetime'], "%Y-%m-%dT%H:%M:%S")
        field_values_dict['submission_pack_id'] = manifest_file_dict['submissionpack_id']
        field_values_dict['submission_pack_version'] = manifest_file_dict['submissionpack_submissionpackversion']
        field_values_dict['name'] = manifest_file_dict['submissionpack_name']
        field_values_dict['reference'] = manifest_file_dict['submissionpack_reference']
        field_values_dict['original_file_uploaded'] = manifest_file_dict['original_file_uploaded']
        field_values_dict['manifest_file_name'] = manifest_file_name
        field_values_dict['data_file_name'] = file_name
        field_values_dict['load_time_timestamp'] = datetime.now()
        field_values_dict['project_name'] = 'CCP-SST'
        field_values_dict['dataset_name'] = manifest_file_dict['formset_name']
        field_values_dict['load_date'] = str(datetime.date(datetime.now()))
    else:
        field_values_dict['ingestion_id'] = ingestion_id
        field_values_dict['entity_id'] = 'NA'
        field_values_dict['entity_name'] = 'NA'
        field_values_dict['entity_reference'] = 'NA'
        field_values_dict['submission_date_time'] = datetime.now()
        field_values_dict['submission_pack_id'] = 'NA'
        field_values_dict['submission_pack_version'] = 'NA'
        field_values_dict['name'] = 'NA'
        field_values_dict['reference'] = 'NA'
        field_values_dict['original_file_uploaded'] = 'NA'
        field_values_dict['manifest_file_name'] = 'NA'
        field_values_dict['data_file_name'] = file_name
        field_values_dict['load_time_timestamp'] = datetime.now()
        field_values_dict['project_name'] = 'CCP-SST'
        field_values_dict['dataset_name'] = 'NA'
        field_values_dict['load_date'] = str(datetime.date(datetime.now()))
    return field_values_dict
