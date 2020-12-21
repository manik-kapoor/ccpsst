import json
import logging
import sys
import os
from datetime import datetime

from app.common.constants.constants import LQ_DATASET_NAME, CR_DATASET_NAME
from app.common.constants.date_formats import DATE_FILENAME_FORMAT
from app.common.constants.logging_constants import ZoneHeaders
from app.common.data_access import utils_hdfs as  hdfs
from app.common.utils.context import initialize_hive_warehouse_session
from app.common.utils.error_handler import exit_with_notification
from app.common.utils.util_functions import is_email_valid, extract_ccp_identity_from_filename
from app.common.utils.app_logger import initialize_logging
from app.structured_zone.xml_ingestion.constants.error_message import ExceptionMessage as MSG


def describe_environments(args):
    log.info(CCP_SST)
    log.info("app_name:                                                     %s" % args.app_name)
    log.info("environment:                                                  %s" % args.environment)
    log.info("ingestion_id:                                                 %s" % args.ingestion_id)
    log.info("input_file_name:                                              %s" % args.input_file_name)
    log.info("xml_hdfs_path:                                                %s" % args.xml_hdfs_path)
    log.info("logs_hdfs_path:                                               %s" % args.logs_hdfs_path)
    log.info("manifest_hdfs_path:                                           %s" % args.manifest_hdfs_path)
    log.info("sender_email:                                                 %s" % args.sender_email)
    log.info("recipient_email:                                              %s" % args.recipient_email)
    log.info("sz_database:                                                  %s" % args.sz_database)
    log.info("mosr_database:                                                %s" % args.mosr_database)
    log.info("party_table:                                                  %s" % args.party_table)
    log.info("ref_database:                                                 %s" % args.ref_database)
    log.info("rz_database:                                                  %s" % args.rz_database)
    log.info("mil_table_name:                                               %s" % args.mil_table_name)
    log.info("country_table:                                                %s" % args.country_table)
    log.info("currency_table:                                               %s" % args.currency_table)
    log.info("fx_rates_table:                                               %s" % args.fx_rates_table)
    log.info("cz_database:                                                  %s" % args.cz_database)


def run(hive_context, arguments):
    """
    Main ETL pipeline for each of the ETL Layers
    :param hive_context: HiveContext
    :param arguments: Application arguments
    """
    log.info(ZoneHeaders.RAW_ZONE)
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    xml_file_name, xml_hdfs_path, manifest_file_contents, manifest_hdfs_path = raw_zone.run(
        hc=hive_context,
        environment=arguments.environment,
        ingestion_id=arguments.ingestion_id,
        input_file_name=arguments.input_file_name,
        manifest_hdfs_path=arguments.manifest_hdfs_path,
        xml_hdfs_path=arguments.xml_hdfs_path,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        send=send)

    log.info(ZoneHeaders.STRUCTURED_ZONE)

    ccp_from_filename_dict = extract_ccp_identity_from_filename(xml_file_name)
    if ccp_from_filename_dict['DATASET_NAME'] == LQ_DATASET_NAME:
        config = json.loads(open_file(package_path=root, file_path=lq_xml_config_path).read())
    elif ccp_from_filename_dict['DATASET_NAME'] == CR_DATASET_NAME:
        config = json.loads(open_file(package_path=root, file_path=cr_xml_config_path).read())
    else:
        exit_with_notification(xml_file_name + MSG.DATASET_NAME_INVALID, arguments.sender_email,
                               arguments.recipient_email,
                               xml_file_name, send)

    structured_zone.etl(
        hc=hive_context,
        xml_path=xml_hdfs_path,
        config=config,
        input_file_name=xml_file_name,
        manifest_file_contents=manifest_file_contents,
        database=arguments.sz_database,
        ingestion_id=arguments.ingestion_id,
        ref_database=arguments.mosr_database,
        party=arguments.party_table,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=send
    )

    mil.load_ingestion_log_record(mil.MilStageName.STRUCTURED, mil.MilStageMessage.HIVE_SUCCESS, datetime.now(),
                                  mil.MilStageStatus.SUCCESS)

    log.info(ZoneHeaders.REFINED_ZONE)

    refined_zone.run_refined(
        hc=hive_context,
        sz_database=arguments.sz_database,
        rz_database=arguments.rz_database,
        mosr_database=arguments.mosr_database,
        ref_database=arguments.ref_database,
        mil_table_name=arguments.mil_table_name,
        party=arguments.party_table,
        country=arguments.country_table,
        currency=arguments.currency_table,
        fx_rates=arguments.fx_rates_table,
        input_file_name=xml_file_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=send
    )

    log.info(ZoneHeaders.CONSUME_ZONE)

    consume_zone.run_consume(
        hc=hive_context,
        rz_database=arguments.rz_database,
        cz_database=arguments.cz_database,
        ref_database=arguments.ref_database,
        mil_table_name=arguments.mil_table_name,
        input_file_name=xml_file_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=send
    )

    log_filename = '_'.join([xml_file_name, sc.applicationId, start_time])
    os.rename(os.path.join(arguments.local_log_path, start_time), log_filename)
    hdfs.put_file(os.path.join(arguments.local_log_path, log_filename), arguments.logs_hdfs_path, remove_local=True)

    log.info('Finished pipeline. Removing files from HDFS')
    hdfs.remove_file(manifest_hdfs_path)
    hdfs.remove_file(xml_hdfs_path)


if __name__ == '__main__':
    from app.common import root
    from app.common.data_access.fs import open_file
    from app.arguments import get_options
    from app.raw_zone import worker as raw_zone
    from app.structured_zone.xml_ingestion import worker as structured_zone
    from app.structured_zone import xml_config_path, lq_xml_config_path, cr_xml_config_path
    from app.refined_zone import pipeline as refined_zone
    from app.consume_zone import pipeline as consume_zone
    from app import CCP_SST
    from app.common.utils import master_ingestion_log as mil

    args = get_options(args=sys.argv)
    start_time = datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    initialize_logging(args.app_name, args.local_log_path, log_filename=start_time, log_level=logging.INFO)
    log  = logging.getLogger('Execution')
    describe_environments(args=args)
    hc = initialize_hive_warehouse_session(args)
    sc = hc.session().sparkContext
    run(hive_context=hc, arguments=args)

    sys.exit()
