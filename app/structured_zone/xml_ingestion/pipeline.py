import json
import logging

from app.common.constants.logging_constants import ZoneHeaders

from app.common import root
from app.common.data_access import utils_hdfs as hdfs
from app.common.data_access.fs import open_file
from app.common.master_ingestion_log import *
from app.common.utils.util_functions import is_email_valid
from app.structured_zone import xml_config_path
from app.structured_zone.xml_ingestion.constants.error_message import ExceptionMessage as MSG

logging.basicConfig(level=logging.INFO)
log = logging.getLogger('CCPSST - Structured Zone - XML File Ingestion')


def describe_environments(args):
    log.info(ZoneHeaders.STRUCTURED_ZONE)
    log.info("app_name:                                                 %s" % args.app_name)
    log.info("target_database:                                          %s" % args.target_database)
    log.info("input_file_path:                                          %s" % args.input_file_path)
    log.info("input_file_name:                                          %s" % args.input_file_name)
    log.info("manifest_file_path:                                       %s" % args.manifest_file_path)
    log.info("ingestion_id:                                             %s" % args.ingestion_id)
    log.info("ref_database:                                             %s" % args.ref_database)
    log.info("party_table:                                              %s" % args.party_table)
    log.info("sender_email:                                             %s" % args.sender_email)
    log.info("recipient_email:                                          %s" % args.recipient_email)
    log.info("environment_name:                                         %s" % args.environment_name)


if __name__ == '__main__':
    from app.common.utils.context import initialize_spark_context, initialize_hive_context
    from app.structured_zone.xml_ingestion.arguments import get_options
    from app.structured_zone.xml_ingestion.worker import etl
    from app.common.utils.shell_interface import remove_file_from_hdfs

    arguments = get_options(sys.argv)
    describe_environments(arguments)
    send = is_email_valid([arguments.sender_email, arguments.recipient_email])

    sc = initialize_spark_context(arguments)
    hc = initialize_hive_context(sc)
    config = json.loads(open_file(package_path=root, file_path=xml_config_path).read())

    manifest_file_contents = hdfs.get_hdfs_file_contents(input_file=arguments.manifest_file_path)

    try:
        etl(
            hc=hc,
            xml_path=arguments.input_file_path,
            config=config,
            input_file_name=arguments.input_file_name,
            manifest_file_contents=manifest_file_contents,
            database=arguments.target_database,
            ingestion_id=arguments.ingestion_id,
            ref_database=arguments.ref_database,
            party=arguments.party_table,
            sender_email=arguments.sender_email,
            recipient_email=arguments.recipient_email,
            send=send
        )
        load_ingestion_log_record(stage_name=MilStageName.STRUCTURED, stage_message=MilStageMessage.HIVE_SUCCESS,
                                  stage_timestamp=datetime.now(), stage_status=MilStageStatus.SUCCESS)
    except Exception as e:
        log.error(MSG.INGESTION_FAILED + str(e))
        load_ingestion_log_record(stage_name=MilStageName.STRUCTURED, stage_message=MilStageMessage.HIVE_FAILURE,
                                  stage_timestamp=datetime.now(), stage_status=MilStageStatus.FAILURE)

    remove_file_from_hdfs(arguments.input_file_path)

    sys.exit()
