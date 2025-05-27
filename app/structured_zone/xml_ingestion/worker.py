import re

from etl_framework.common.constants.constants import TMP_JOIN, HIVE_APPEND
from etl_framework.common.constants.operators import COMMA
from etl_framework.common.data_access.utils_hive import get_table_partitions, write_dataframe_to_hive_table
from etl_framework.common.utils.master_ingestion_log import MilStageName, MilStageMessage, MilStageStatus
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs
from etl_framework.common.utils.utils_spark import add_column_to_dataframe, is_dataframe_non_empty, is_dataframe_empty
from etl_framework.common.utils.xml_utilities.transformation_functions import read_xml_as_dataframe

from app.common.constants.constants import STRUCTURED_ZONE, CCPSST_DATASET
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.constants.messages import ExceptionMessage as MSG
from app.structured_zone.xml_ingestion.transform import transform_reporting_header, transform_submission, logging
from app.structured_zone.xml_ingestion.validation import is_lei_missing, check_duplicate_submission

log = logging.getLogger('Execution')


def run_structured(environment, hc, xml_path, config, input_file_name, manifest_values, database, ref_database, party,
                   ref_mil_database, mil_table_name, sender_email, recipient_email, send, zip_file_name):
    """
    ETL Pipeline for the submission data.
        - Reads the XML and transforms it into a dataframe
        - Validates if the LEI that the reporting header exists in the party table. If not, the pipeline is interrupted.
        - Applies every transformation needed based on the JSON config file for either Liquidity or Credit submission
        - Writes the contents into all the different tables (reporting header and 10 submission tables) according to
          the dataset
        - Joins the reporting header with the submission columns by using a temporary column
    """
    log.info('Starting CCPSST Structured Zone Pipeline')
    log.info("Checking if MIL table has success entry for Validation.")
    dataset_name = CCPSST_DATASET
    mil_df = get_master_ingestion_log(hc, ref_mil_database, mil_table_name, input_file_name, MilStageName.STRUCTURED,
                                      MilStageName.VALIDATION, sender_email, recipient_email, send, zip_file_name,
                                      environment)
    try:
        ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
        dataset_name = ccp_from_filename_dict['DATASET_NAME']
        table = config['reporting_header']['table']
        tag = config['reporting_header']['tag']
        columns_to_add = config['reporting_header']['columns_to_add']
        submission_exclude_columns = config['reporting_header']['submission_exclude_columns']
        submission_tables_partitions = config['reporting_header']['submission_tables_partitions']
        submission_tables_partitions = submission_tables_partitions.split(COMMA)
        namespace = None
        header_df = read_xml_as_dataframe(hc, xml_path, tag)

        if is_dataframe_empty(header_df):
            log.info("As namespace is not boeccp, looking for namespace in xml file")
            file_head_df = hc.session().read.text(xml_path).limit(50)
            file_header_list = [ele.__getattr__('value') for ele in file_head_df.collect()]
            r = re.compile(".*:ReportingHeader>")
            df_rh_rh = list(filter(r.match, file_header_list))[0]
            namespace = re.findall("<(.+):ReportingHeader>", str(df_rh_rh))[0]
            log.info("Namespace is - " + namespace)
            tag = namespace + re.sub(r'^.*?:', ':', tag)
            header_df = read_xml_as_dataframe(hc, xml_path, tag)

        check_duplicate_submission(hc, database, input_file_name, sender_email, recipient_email, send,
                                   ccp_from_filename_dict, zip_file_name, environment)
        header_df = transform_reporting_header(hc, header_df, config, input_file_name, manifest_values,
                                               columns_to_add, database, table, namespace)
        log.info("Transformation done for header table")
        if is_lei_missing(header_df, hc, ref_database, party):
            log.info("LEI missing so update MIL as a failure")
            mil_df = update_mil(mil_df, MilStageName.STRUCTURED, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
            write_dataframe_to_hive_table(mil_df, ref_mil_database, mil_table_name, HIVE_APPEND,
                                          partitions=get_table_partitions(hc, ref_mil_database, mil_table_name))
            log.info("Removing xml file from HDFS")
            remove_file_from_hdfs(xml_path)
            exit_with_ccpsst_notification(
                message=MSG.NO_MATCHING_LEI,
                sender=sender_email, recipient=recipient_email, env=environment, dataset_name=dataset_name,
                stage=STRUCTURED_ZONE, zip_file_name=zip_file_name, xml_file_name=input_file_name,
                send_email=send)

        header_df.cache()

        write_dataframe_to_hive_table(header_df, database, table, HIVE_APPEND, cache_df=True)

        header_df = add_column_to_dataframe(header_df, TMP_JOIN, 1)

        for submission in config['submissions']:
            log.info('Reading data for table ' + submission['table'] + ' into a dataframe')
            tag = submission['tag']
            tag = namespace + re.sub(r'^.*?:', ':', tag) if namespace else tag
            df = read_xml_as_dataframe(hc, xml_path, tag)
            df.cache()
            if is_dataframe_non_empty(df):
                df = transform_submission(hc, df, header_df, submission, columns_to_add, submission_exclude_columns,
                                          database, namespace)
                write_dataframe_to_hive_table(df, database, submission['table'], HIVE_APPEND,
                                              partitions=submission_tables_partitions, cache_df=True)
            else:
                log.info("caching empty table cached_{0}_{1}".format(database, submission['table']))
                df.cache().createOrReplaceTempView("cached_{0}_{1}".format(database, submission['table']))
                log.info(MSG.SKIP_TABLE_STRUCTURED + submission['table'])

        mil_df = update_mil(mil_df, MilStageName.STRUCTURED, MilStageMessage.HIVE_SUCCESS, MilStageStatus.SUCCESS)
        write_dataframe_to_hive_table(mil_df, ref_mil_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_mil_database, mil_table_name))

    except Exception as e:
        log.info("Unexpected exception")
        log.info(e)

        mil_df = update_mil(mil_df, MilStageName.STRUCTURED, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_mil_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_mil_database, mil_table_name))
        log.info("Removing xml file from HDFS")
        remove_file_from_hdfs(xml_path)

        exit_with_ccpsst_notification(
            message=MSG.INGESTION_FAILED % input_file_name,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset_name, stage=STRUCTURED_ZONE, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )
