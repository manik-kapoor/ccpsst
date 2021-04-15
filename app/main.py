import os
import sys

import logging
from datetime import datetime
from etl_framework.common.constants.date_formats import DATE_FILENAME_FORMAT
from etl_framework.common.constants.logging_constants import ZoneHeaders
from etl_framework.common.data_access import utils_hdfs as hdfs
from etl_framework.common.utils.app_logger import initialize_logging
from etl_framework.common.utils.context import initialize_hive_warehouse_session
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs
from etl_framework.common.utils.util_functions import is_email_valid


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
    log.info("ref_database:                                                 %s" % args.ref_database)
    log.info("party_table:                                                  %s" % args.party_table)
    log.info("gov_database:                                                 %s" % args.gov_database)
    log.info("rz_database:                                                  %s" % args.rz_database)
    log.info("mil_table_name:                                               %s" % args.mil_table_name)
    log.info("country_table:                                                %s" % args.country_table)
    log.info("currency_table:                                               %s" % args.currency_table)
    log.info("fx_rates_table:                                               %s" % args.fx_rates_table)
    log.info("cz_database:                                                  %s" % args.cz_database)
    log.info("ccp_database:                                                 %s" % args.ccp_database)
    log.info("ccp_table:                                                    %s" % args.ccp_table)


def run(hive_context, arguments):
    """
    Main ETL pipeline for each of the ETL Layers
    :param hive_context: HiveContext
    :param arguments: Application arguments
    """
    log.info(ZoneHeaders.RAW_ZONE)
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    xml_file_name, config, xml_hdfs_path, manifest_values, manifest_hdfs_path = raw_zone.run_raw(
        hc=hive_context,
        environment=arguments.environment,
        ingestion_id=arguments.ingestion_id,
        input_file_name=arguments.input_file_name,
        manifest_hdfs_path=arguments.manifest_hdfs_path,
        xml_hdfs_path=arguments.xml_hdfs_path,
        ref_mil_database=arguments.gov_database,
        mil_table=arguments.mil_table_name,
        sender=arguments.sender_email,
        recipient=arguments.recipient_email,
        send=send)

    log.info(ZoneHeaders.STRUCTURED_ZONE)

    structured_zone.run_structured(
        environment=arguments.environment,
        hc=hive_context,
        xml_path=xml_hdfs_path,
        config=config,
        zip_file_name=arguments.input_file_name,
        input_file_name=xml_file_name,
        manifest_values=manifest_values,
        database=arguments.sz_database,
        ref_database=arguments.ref_database,
        party=arguments.party_table,
        ref_mil_database=arguments.gov_database,
        mil_table_name=arguments.mil_table_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=send
    )

    log.info('Removing XML and Manifest files from HDFS')
    remove_file_from_hdfs(manifest_hdfs_path + "/" + '*.manifest' )
    remove_file_from_hdfs(xml_hdfs_path + "/" + '*.xml')

    log.info(ZoneHeaders.REFINED_ZONE)

    refined_zone.run_refined(
        hc=hive_context,
        sz_database=arguments.sz_database,
        rz_database=arguments.rz_database,
        mosr_database=arguments.ref_database,
        ref_database=arguments.gov_database,
        mil_table_name=arguments.mil_table_name,
        party=arguments.party_table,
        country=arguments.country_table,
        currency=arguments.currency_table,
        fx_rates=arguments.fx_rates_table,
        input_file_name=xml_file_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        ccp_database=arguments.ccp_database,
        ccp_table=arguments.ccp_table,
        send=send,
        environment=arguments.environment,
        zip_file_name=arguments.input_file_name
    )

    log.info(ZoneHeaders.CONSUME_ZONE)

    consume_zone.run_consume(
        hc=hive_context,
        rz_database=arguments.rz_database,
        cz_database=arguments.cz_database,
        ref_database=arguments.gov_database,
        mil_table_name=arguments.mil_table_name,
        input_file_name=xml_file_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=send,
        environment=arguments.environment,
        zip_file_name=arguments.input_file_name
    )

    log_filename = '_'.join([xml_file_name, sc.applicationId, start_time])
    os.rename(os.path.join(arguments.local_log_path, start_time), log_filename)
    hdfs.put_file(os.path.join(arguments.local_log_path, log_filename), arguments.logs_hdfs_path, remove_local=True)
    log.info('Finished pipeline.')


if __name__ == '__main__':
    from app.arguments import get_options
    from app.raw_zone import worker as raw_zone
    from app.structured_zone.xml_ingestion import worker as structured_zone
    from app.refined_zone import pipeline as refined_zone
    from app.consume_zone import pipeline as consume_zone
    from app import CCP_SST

    args = get_options(args=sys.argv)
    start_time = datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    state_logger, log = initialize_logging(args.app_name, args.local_log_path, log_filename=start_time,
                                           log_level=logging.INFO)
    describe_environments(args=args)
    hc = initialize_hive_warehouse_session(args)
    sc = hc.session().sparkContext
    run(hive_context=hc, arguments=args)

    sys.exit()
