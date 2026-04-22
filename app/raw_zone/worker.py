import json
import logging
import os
import re
from datetime import datetime
from typing import Any, Dict, Optional, Tuple

from etl_framework.common.data_access.fs import open_file
from etl_framework.common.data_access.utils_hdfs import is_hdfs_file_exists
from etl_framework.common.utils import master_ingestion_log as mil
from etl_framework.common.utils.master_ingestion_log import MilStageMessage, MilStageName, MilStageStatus
from etl_framework.common.utils.shell_interface import get_hdfs_file_contents, remove_file_from_hdfs
from etl_framework.common.utils.util_functions import get_file_name_without_extension, write_data_to_text_file
from etl_framework.common.utils.xml_utilities.general_functions import get_xml_object_from_raw_input, \
    get_xsd_object_from_xsd_contents, get_element_tree_from_xml_contents
from etl_framework.common.utils.xml_utilities.validation_functions import is_xml_valid_against_xsd, get_xsd_error_log
from etl_framework.common.utils.xml_utilities.xml_parser import extract_values_from_xml_as_dict

from app.common import root
from app.common.constants.constants import LQ_DATASET_NAME, CR_DATASET_NAME, EMAIL_LQ_DATASET_NAME, \
    EMAIL_CR_DATASET_NAME, RAW_ZONE, INVALID_DATASET, DATASET_NOT_AVAILABLE, CCPSST_2027_SCHEMA_VERSION
from app.common.constants.regex_constants import XML_FILE_NAME_REGEX, XSD_WARNING_PATTERN_REGEX, CCP_NAME_REGEX
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.master_ingestion_log_utils import generate_mil_fxd_fields_manifest
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.constants.messages import ErrorMessage as MSG
from app.raw_zone import xsd_liquidity_path, xsd_credit_path, xsd_ccpsst_2027_path
from app.structured_zone import lq_xml_config_path, cr_xml_config_path, ccpsst_2027_xml_config_path
from app.structured_zone.manifest import manifest_config_path

log = logging.getLogger('Execution')


def is_ccpsst_2027_submission(manifest_values: Dict[str, Any]) -> bool:
    """Returns True if the manifest indicates a CCPSST 2027 schema submission."""
    mapped_schema_version = (manifest_values.get('mappedschema_version') or '').strip()
    return mapped_schema_version == CCPSST_2027_SCHEMA_VERSION


def run_raw_ccpsst_2027(
        hc: Any,
        environment: str,
        ingestion_id: str,
        input_file_name: str,
        manifest_hdfs_path: str,
        xml_hdfs_path: str,
        ref_mil_database: str,
        mil_table: str,
        sender: str,
        recipient: str,
        send: bool,
) -> Tuple[str, Optional[Dict[str, Any]], str, Dict[str, Any]]:
    """
    Standalone raw zone pipeline for CCPSST 2027 submissions. Entirely independent of the existing
    Liquidity/Credit code paths. Validates the submission XML against the CCPSST 2027 XSD and
    initialises MIL. Returns the same tuple contract as run_raw.

    :param hc: HiveContext
    :param environment: Environment
    :param ingestion_id: Ingestion id from Bedrock
    :param input_file_name: Name of the zip file
    :param manifest_hdfs_path: HDFS Path where the manifest file is stored
    :param xml_hdfs_path: HDFS Path where the XML file is stored
    :param ref_mil_database: Reference MIL database
    :param mil_table: MIL table
    :param sender: Sender email address
    :param recipient: Recipient email address
    :param send: Flag to decide whether to send email notification
    :returns tuple of (xml_file_name, config, xml_hdfs_absolute_path, manifest_values)
    """
    manifest_file_name = get_file_name_without_extension(input_file_name) + '.manifest'
    manifest_hdfs_absolute_path = os.path.join(manifest_hdfs_path, manifest_file_name)

    log.info('CCPSST 2027: Checking if file ' + manifest_file_name + ' exists on HDFS path ' + manifest_hdfs_path)

    if not is_hdfs_file_exists(manifest_hdfs_absolute_path):
        static_fields_dict = generate_mil_fxd_fields_manifest(ingestion_id, None, manifest_file_name, input_file_name)
        mil.initialize(environment, hc, static_fields_dict, database=ref_mil_database, table=mil_table)
        mil.load_ingestion_log_record(MilStageName.INITIATION, MilStageMessage.INITIATION_FAILURE, datetime.now(),
                                      MilStageStatus.FAILURE)
        exit_with_ccpsst_notification(
            message=MSG.FILE_NOT_AVAILABLE % manifest_file_name, sender=sender, recipient=recipient, env=environment,
            dataset_name=DATASET_NOT_AVAILABLE, stage=RAW_ZONE, zip_file_name=input_file_name, send_email=send
        )

    log.info('CCPSST 2027: Reading manifest file: ' + manifest_hdfs_absolute_path)
    manifest_file_contents = get_hdfs_file_contents(manifest_hdfs_absolute_path)
    manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_contents)
    manifest_cfg = json.loads(open_file(package_path=root, file_path=manifest_config_path).read())
    manifest_values = extract_values_from_xml_as_dict(manifest_element_tree, manifest_cfg, 'tag_value',
                                                      'path_to_tag', 'tag_name', 'column_name')
    xml_name = manifest_values['xml_file_name']
    xml_file_name = re.search(XML_FILE_NAME_REGEX, xml_name).group()

    ccp_name = re.search(CCP_NAME_REGEX, xml_file_name).group()
    dataset_name = EMAIL_CR_DATASET_NAME

    xml_hdfs_path = xml_hdfs_path + '/' + ccp_name + '/' + CR_DATASET_NAME
    xml_hdfs_absolute_path = xml_hdfs_path + '/' + xml_name

    log.info('CCPSST 2027: Checking if file ' + xml_name + ' exists on HDFS path ' + xml_hdfs_path)

    if not is_hdfs_file_exists(xml_hdfs_absolute_path):
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        exit_with_ccpsst_notification(
            message=MSG.FILE_NOT_AVAILABLE % xml_name, sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=RAW_ZONE, zip_file_name=input_file_name, xml_file_name=xml_name,
            send_email=send
        )

    log.info('CCPSST 2027: Reading XML file: ' + xml_hdfs_absolute_path)
    xml_file_contents = get_hdfs_file_contents(xml_hdfs_absolute_path)
    xml_object = get_xml_object_from_raw_input(xml_file_contents)

    static_fields_dict = generate_mil_fxd_fields_manifest(ingestion_id, manifest_values, manifest_file_name,
                                                          xml_file_name)
    mil.initialize(environment, hc, static_fields_dict, database=ref_mil_database, table=mil_table)
    mil.load_ingestion_log_record(MilStageName.INITIATION, MilStageMessage.INITIATION_SUCCESS, datetime.now(),
                                  MilStageStatus.SUCCESS)

    xsd_contents = open_file(package_path=root, file_path=xsd_ccpsst_2027_path).read()
    config = json.loads(open_file(package_path=root, file_path=ccpsst_2027_xml_config_path).read())

    try:
        xsd = get_xsd_object_from_xsd_contents(xsd_contents)
    except TypeError as e:
        log.debug(str(e))
        if isinstance(xsd_contents, bytes):
            xsd_contents = xsd_contents.decode('utf-8')
        elif isinstance(xsd_contents, str):
            xsd_contents = xsd_contents.encode('utf-8')
        xsd = get_xsd_object_from_xsd_contents(xsd_contents)

    if is_xml_valid_against_xsd(xsd, xml_object):
        log.info('CCPSST 2027: XML file is valid, adding validation entry in MIL table')
        mil.load_ingestion_log_record(MilStageName.VALIDATION, MilStageMessage.VALIDATION_SUCCESS, datetime.now(),
                                      MilStageStatus.SUCCESS)
        log.info('CCPSST 2027: Removing manifest file from HDFS location.')
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        return xml_file_name, config, xml_hdfs_absolute_path, manifest_values

    else:
        error_log_file = write_data_to_text_file(
            [error for error in get_xsd_error_log(xsd) if not re.match(XSD_WARNING_PATTERN_REGEX, error)],
            xml_file_name + '.txt')
        mil.load_ingestion_log_record(MilStageName.VALIDATION, MilStageMessage.VALIDATION_FAILURE, datetime.now(),
                                      MilStageStatus.FAILURE)
        failure_message = '''
        {XSD_VALIDATION_FAILURE_LINE1}{dataset_name}
        {BEEDS_ZIP_FILE_FAILURE}{input_file_name}
        {XSD_VALIDATION_FAILURE_LINE2}{xml_file_name}
        {XSD_VALIDATION_FAILURE_LINE3}
        '''.format(XSD_VALIDATION_FAILURE_LINE1=MSG.XSD_VALIDATION_FAILURE_LINE1, dataset_name=dataset_name,
                   BEEDS_ZIP_FILE_FAILURE=MSG.BEEDS_ZIP_FILE_FAILURE, input_file_name=input_file_name,
                   XSD_VALIDATION_FAILURE_LINE2=MSG.XSD_VALIDATION_FAILURE_LINE2, xml_file_name=xml_file_name,
                   XSD_VALIDATION_FAILURE_LINE3=MSG.XSD_VALIDATION_FAILURE_LINE3)
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        remove_file_from_hdfs(xml_hdfs_absolute_path)
        exit_with_ccpsst_notification(
            message=failure_message,
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=RAW_ZONE, zip_file_name=input_file_name, xml_file_name=xml_name,
            send_email=send, file_attachment=error_log_file
        )


def run_raw(hc, environment, ingestion_id, input_file_name, manifest_hdfs_path, xml_hdfs_path, ref_mil_database,
            mil_table, sender, recipient, send):
    """
    Function to extract the XML file name, validate the XML schema and initialize MIL. If any of the files are not
    available on HDFS, or the XML schema validation fails, the application should be interrupted and an entry to the MIL
    table should be added.

    When both files exist, the MIL entries should contain values extracted from the Manifest file and a Success entry
    should be inserted.

    The function will return values used as input for the structured zone
    Input parameters:
    :param hc: HiveContext
    :param environment: Environment
    :param ingestion_id: Ingestion id from Bedrock
    :param input_file_name: Name of the zip file
    :param manifest_hdfs_path: HDFS Path where the manifest file is stored
    :param xml_hdfs_path: HDFS Path where the XML file is store
    :param ref_mil_database: Reference MIL database
    :param mil_table: MIL table
    :param sender: Sender email address
    :param recipient: Recipient email address
    :param send: Flag to decide whether the connection to the email
    :returns
    - xml_file_name: Name of the submission file
    - config: Config dictionary, containing the Json config for a submission (Credit/Liquidity)
    - xml_hdfs_absolute_path: HDFS path to the submission file
    - manifest_file_contents: Contents of the manifest file
    - manifest_hdfs_absolute_path: HDFS path to the manifest file

    """
    manifest_file_name = get_file_name_without_extension(input_file_name) + '.manifest'
    manifest_hdfs_absolute_path = os.path.join(manifest_hdfs_path, manifest_file_name)

    log.info('Checking if file ' + manifest_file_name + ' exists on HDFS path ' + manifest_hdfs_path)

    if not is_hdfs_file_exists(manifest_hdfs_absolute_path):
        static_fields_dict = generate_mil_fxd_fields_manifest(ingestion_id, None, manifest_file_name, input_file_name)
        mil.initialize(environment, hc, static_fields_dict, database=ref_mil_database, table=mil_table)
        mil.load_ingestion_log_record(MilStageName.INITIATION, MilStageMessage.INITIATION_FAILURE, datetime.now(),
                                      MilStageStatus.FAILURE)
        exit_with_ccpsst_notification(
            message=MSG.FILE_NOT_AVAILABLE % manifest_file_name, sender=sender, recipient=recipient, env=environment,
            dataset_name=DATASET_NOT_AVAILABLE, stage=RAW_ZONE, zip_file_name=input_file_name, send_email=send
        )

    log.info('Reading Manifest file: ' + manifest_hdfs_absolute_path + ' exists on HDFS path ' + manifest_hdfs_path)
    manifest_file_contents = get_hdfs_file_contents(manifest_hdfs_absolute_path)
    manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_contents)
    config = json.loads(open_file(package_path=root, file_path=manifest_config_path).read())
    manifest_values = extract_values_from_xml_as_dict(manifest_element_tree, config, 'tag_value', 'path_to_tag',
                                                      'tag_name', 'column_name')

    if is_ccpsst_2027_submission(manifest_values):
        return run_raw_ccpsst_2027(hc, environment, ingestion_id, input_file_name, manifest_hdfs_path,
                                   xml_hdfs_path, ref_mil_database, mil_table, sender, recipient, send)

    xml_name = manifest_values['xml_file_name']
    xml_file_name = re.search(XML_FILE_NAME_REGEX, xml_name).group()

    ccp_from_filename_dict = extract_ccp_identity_from_filename(xml_file_name)

    dataset_name = ccp_from_filename_dict['DATASET_NAME']
    ccp_name = re.search(CCP_NAME_REGEX, xml_file_name).group()

    xml_hdfs_path = xml_hdfs_path + '/' + ccp_name + '/' + dataset_name
    xml_hdfs_absolute_path = xml_hdfs_path + '/' + xml_name

    log.info('Checking if file ' + xml_name + ' exists on HDFS path ' + xml_hdfs_path)

    if not is_hdfs_file_exists(xml_hdfs_absolute_path):
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        exit_with_ccpsst_notification(
            message=MSG.FILE_NOT_AVAILABLE % xml_name, sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=RAW_ZONE, zip_file_name=input_file_name, xml_file_name=xml_name,
            send_email=send
        )

    log.info('Reading the XML File: ' + xml_hdfs_absolute_path)
    xml_file_contents = get_hdfs_file_contents(xml_hdfs_absolute_path)
    xml_object = get_xml_object_from_raw_input(xml_file_contents)

    log.info('Removing zip file name from XML name')

    static_fields_dict = generate_mil_fxd_fields_manifest(ingestion_id, manifest_values, manifest_file_name,
                                                          xml_file_name)
    mil.initialize(environment, hc, static_fields_dict, database=ref_mil_database, table=mil_table)
    mil.load_ingestion_log_record(MilStageName.INITIATION, MilStageMessage.INITIATION_SUCCESS, datetime.now(),
                                  MilStageStatus.SUCCESS)

    xsd_contents = ''
    if ccp_from_filename_dict['DATASET_NAME'] == LQ_DATASET_NAME:
        dataset_name = EMAIL_LQ_DATASET_NAME
        xsd_contents = open_file(package_path=root, file_path=xsd_liquidity_path).read()
        config = json.loads(open_file(package_path=root, file_path=lq_xml_config_path).read())
    elif ccp_from_filename_dict['DATASET_NAME'] == CR_DATASET_NAME:
        dataset_name = EMAIL_CR_DATASET_NAME
        xsd_contents = open_file(package_path=root, file_path=xsd_credit_path).read()
        config = json.loads(open_file(package_path=root, file_path=cr_xml_config_path).read())
    else:
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        remove_file_from_hdfs(xml_hdfs_absolute_path)
        exit_with_ccpsst_notification(
            message=MSG.DATASET_NAME_INVALID % ccp_from_filename_dict['DATASET_NAME'],
            sender=sender, recipient=recipient, env=environment,
            dataset_name=INVALID_DATASET, stage=RAW_ZONE, zip_file_name=input_file_name, xml_file_name=xml_name,
            send_email=send)

    # Handle byte contents for PY3
    try:
        xsd = get_xsd_object_from_xsd_contents(xsd_contents)
    except TypeError as e:
        log.debug(str(e))
        if isinstance(xsd_contents, bytes):
            xsd_contents = xsd_contents.decode('utf-8')
        elif isinstance(xsd_contents, str):
            xsd_contents = xsd_contents.encode('utf-8')

        xsd = get_xsd_object_from_xsd_contents(xsd_contents)

    if is_xml_valid_against_xsd(xsd, xml_object):
        log.info('The XML file is valid, adding validation entry in MIL table')
        mil.load_ingestion_log_record(MilStageName.VALIDATION, MilStageMessage.VALIDATION_SUCCESS, datetime.now(),
                                      MilStageStatus.SUCCESS)
        log.info("Removing manifest file from HDFS location.")
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        return xml_file_name, config, xml_hdfs_absolute_path, manifest_values

    else:
        error_log_file = write_data_to_text_file(
            [error for error in get_xsd_error_log(xsd) if not re.match(XSD_WARNING_PATTERN_REGEX, error)],
            xml_file_name + '.txt')
        mil.load_ingestion_log_record(MilStageName.VALIDATION, MilStageMessage.VALIDATION_FAILURE, datetime.now(),
                                      MilStageStatus.FAILURE)
        failure_message = '''
        {XSD_VALIDATION_FAILURE_LINE1}{dataset_name}
        {BEEDS_ZIP_FILE_FAILURE}{input_file_name}
        {XSD_VALIDATION_FAILURE_LINE2}{xml_file_name}
        {XSD_VALIDATION_FAILURE_LINE3}
        '''.format(XSD_VALIDATION_FAILURE_LINE1=MSG.XSD_VALIDATION_FAILURE_LINE1, dataset_name=dataset_name,
                   BEEDS_ZIP_FILE_FAILURE=MSG.BEEDS_ZIP_FILE_FAILURE, input_file_name=input_file_name,
                   XSD_VALIDATION_FAILURE_LINE2=MSG.XSD_VALIDATION_FAILURE_LINE2, xml_file_name=xml_file_name,
                   XSD_VALIDATION_FAILURE_LINE3=MSG.XSD_VALIDATION_FAILURE_LINE3)
        remove_file_from_hdfs(manifest_hdfs_absolute_path)
        remove_file_from_hdfs(xml_hdfs_absolute_path)
        exit_with_ccpsst_notification(
            message=failure_message,
            sender=sender, recipient=recipient, env=environment,
            dataset_name=dataset_name, stage=RAW_ZONE, zip_file_name=input_file_name, xml_file_name=xml_name,
            send_email=send, file_attachment=error_log_file
        )
