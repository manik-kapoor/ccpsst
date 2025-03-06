import os
import sys

from etl_framework.common.constants.logging_constants import ZoneHeaders
from etl_framework.common.data_access import utils_hdfs as hdfs
from etl_framework.common.utils import util_functions
from etl_framework.common.utils import utils_zip as zu
from etl_framework.common.utils.app_logger import initialize_logging
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs

from app.common.constants.constants import PRE_INGESTION, DATASET_NOT_AVAILABLE
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.constants.messages import ErrorMessage
from app.raw_zone.pre_ingestion import arguments
from app.raw_zone.pre_ingestion.extract_files import extract_manifest_and_xml


def describe_environment(arguments):
    log.info(ZoneHeaders.RAW_ZONE)
    log.info("input_file:                   %s" % arguments.input_file)
    log.info("xml_output_path:              %s" % arguments.xml_output_path)
    log.info("manifest_output_path:         %s" % arguments.manifest_output_path)
    log.info("json_config:                  %s" % arguments.json_config)
    log.info("sender_email:                 %s" % arguments.sender_email)
    log.info("recipient_email:              %s" % arguments.recipient_email)
    log.info("log_location                  %s" % arguments.log_location)
    log.info("environment                   %s" % arguments.environment)


def run(arguments, json_config, zip_file_name):
    """
    Run the pre ingestion process for the zip file.
    Extracts both the manifest and xml files and uploads both to HDFS
    """
    log.info('Start processing zip %s' % zip_file_name)
    is_file_downloaded = util_functions.is_file_downloaded(arguments.input_file)

    send_email = util_functions.is_email_valid(email_list=[arguments.recipient_email, arguments.sender_email])
    log.info('Are emails valid: %s' % str(send_email))

    log.info('Checking if zip file is valid')
    is_file_healthy = util_functions.check_zip_file_integrity(
        arguments.input_file) if is_file_downloaded else exit_with_ccpsst_notification(
        message=ErrorMessage.DOWNLOAD_NOT_COMPLETE,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        env=arguments.environment,
        dataset_name=DATASET_NOT_AVAILABLE,
        stage=PRE_INGESTION,
        zip_file_name=zip_file_name,
        send_email=send_email)

    log.info('Getting zip file object from input file')
    zip_file = zu.get_source_zip_file(
        arguments.input_file) if is_file_healthy else exit_with_ccpsst_notification(
        message=ErrorMessage.ZIP_FILE_IS_CORRUPT,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        env=arguments.environment,
        dataset_name=DATASET_NOT_AVAILABLE,
        stage=PRE_INGESTION,
        zip_file_name=zip_file_name,
        send_email=send_email)

    log.info('Checking if zip file contains the manifest and xml files')

    zip_file_name = util_functions.get_file_name_without_extension(path=zip_file_name)
    xml_file_name, manifest_file_name, ccp_name, dataset_name = extract_manifest_and_xml(arguments=arguments,
                                                                                         json_config=json_config,
                                                                                         send_email=send_email,
                                                                                         zip_file=zip_file,
                                                                                         zip_file_name=zip_file_name,
                                                                                         env=arguments.environment)

    log.info('Finished extracting files')
    xml_path = os.path.join(arguments.xml_output_path, xml_file_name)
    xml_hdfs_path = arguments.xml_hdfs_path + '/' + ccp_name + '/' + dataset_name
    log.info('Sending file ' + xml_path + ' to HDFS Path ' + xml_hdfs_path)
    hdfs.put_file(xml_path, xml_hdfs_path, True)

    manifest_path = os.path.join(arguments.manifest_output_path, manifest_file_name)
    log.info('Sending file ' + manifest_path + ' to HDFS Path ' + arguments.manifest_hdfs_path)

    if hdfs.is_hdfs_file_exists(arguments.manifest_hdfs_path + '/' + manifest_file_name):
        remove_file_from_hdfs(arguments.manifest_hdfs_path + '/' + manifest_file_name)

    hdfs.put_file(manifest_path, arguments.manifest_hdfs_path, True)

    if _validate_hdfs_file_upload(manifest_hdfs_path=arguments.manifest_hdfs_path,
                                  manifest_file_name=manifest_file_name,
                                  xml_hdfs_path=xml_hdfs_path, xml_file_name=xml_file_name,
                                  manifest_etl_path=manifest_path, xml_etl_path=xml_path):
        log.error(ErrorMessage.EXTRACTION_FAILURE)
        exit_with_ccpsst_notification(
            message=ErrorMessage.EXTRACTION_FAILURE,
            sender=arguments.sender_email,
            recipient=arguments.recipient_email,
            env=arguments.environment,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name,
            send_email=send_email)


def _validate_hdfs_file_upload(manifest_hdfs_path, manifest_file_name, xml_hdfs_path, xml_file_name, manifest_etl_path,
                               xml_etl_path):
    """
    Final validation of the pre-ingestion script to check whether the files are available on HDFS and if they were
    removed from the ETL folder.

    If any of the files aren't available on HDFS for processing or they weren't removed from the ETL folder, it should
    return false

    :param manifest_hdfs_path: Manifest HDFS path
    :param manifest_file_name: Manifest File name
    :param xml_hdfs_path: XML HDFS Path
    :param xml_file_name: XML File name
    :param manifest_etl_path: Manifest ETL location path and filename
    :param xml_etl_path: XML ETL location path and filename
    :return: False if any of the validations fails
    """
    validation_failure = any([
        not hdfs.is_hdfs_file_exists(os.path.join(manifest_hdfs_path, manifest_file_name)),
        not hdfs.is_hdfs_file_exists(os.path.join(xml_hdfs_path, xml_file_name)),
        os.path.isfile(manifest_etl_path),
        os.path.isfile(xml_etl_path)
    ])

    return validation_failure


if __name__ == '__main__':
    arguments = arguments.get_options(sys.argv)
    state_log, log = initialize_logging(spark_app_name='Pre-Ingestion', local_log_path=arguments.log_location)
    describe_environment(arguments)
    json_config = util_functions.load_json_file_as_dict(arguments.json_config)
    file_name = util_functions.get_file_basename(arguments.input_file)
    run(arguments=arguments, json_config=json_config, zip_file_name=file_name)
