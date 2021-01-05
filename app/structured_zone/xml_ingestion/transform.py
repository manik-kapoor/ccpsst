import json

from app.common import root
from app.common.constants.constants import *
from app.common.data_access.fs import open_file
from app.common.data_access.utils_hive import *
from app.common.utils.column_parser import replace_values
from app.common.utils.utils_spark import rename_columns, reorder_columns_according_to_table, cast_columns, \
    add_column_to_dataframe, add_hashed_column_to_dataframe, add_time_column_to_dataframe
from app.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents
from app.constants.operators import *
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable as TBL
from app.structured_zone import complete_manifest_config_path
from app.structured_zone.manifest.manifest_parser import extract_values_from_xml_as_dict

log = logging.getLogger('Execution')


def transform_reporting_header(hc, df, config, input_file_name, manifest_file_content, columns_to_add, database, table,
                               ingestion_id):
    """
    Transforms the reporting header dataframe:
        - Renames all the columns
        - Casts columns to the correct data types
        - Add extra columns
        - Reorder the dataframe according to the corresponding Hive table

        Input Parameters:
            :param hc                      : Hive context
            :param df                      : intermediary Reporting Header dataframe
            :param config                  : Submission file configurations from the Json config file
            :param input_file_name         : Name of the submission file (xml)
            :param manifest_file_content   : Contents of the manifest file
            :param columns_to_add          : Columns to be added to the intermediary reporting header dataframe
            :param database                : Database name (dev/uat/live)
            :param table                   : Name of the reporting header table, i.e ti_cr_reportingheader_1/ti_lq_reportingheader_1
            :param ingestion_id            : Workflow id, propogated from bedrock for the current job

        Return Parameters:
            :param df                      : Final Reporting Header dataframe, which is fit to be written to the reporting header table
    """
    log.info('Transforming header dataframe')
    header = config['reporting_header']

    # Transforms xml header tag structure
    df = cast_columns(df, header['columns_to_cast'])
    df = rename_columns(df, header['columns_to_rename'])

    manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_content)
    manifest_config = json.loads(open_file(package_path=root, file_path=complete_manifest_config_path).read())
    values_dict = extract_values_from_xml_as_dict(manifest_element_tree, manifest_config, 'tag_value',
                                                  'path_to_tag', 'tag_name',
                                                  'column_name')

    # Adds extra columns
    if columns_to_add:
        for key, value in columns_to_add[0].iteritems():
            if key == TBL.FILE_NAME:
                df = add_column_to_dataframe(df, TBL.FILE_NAME, input_file_name)
            elif key == TBL.LOAD_TIME:
                df = add_time_column_to_dataframe(df, TBL.LOAD_TIME, timestamp_type=True)
            elif key != TBL.UNIQUE_ID:
                value = replace_values(value, values_dict)
                df = add_column_to_dataframe(df, key, value.replace(SPACE, BLANK_STRING))

        if TBL.UNIQUE_ID in columns_to_add[0]:
            df = add_hashed_column_to_dataframe(df, TBL.UNIQUE_ID, *df.columns)

    # Reorders the dataframe
    df = reorder_columns_according_to_table(hc, df, get_table_name(database, table))

    return df


def transform_submission(hc, df, header, submission, columns_to_add, submission_exclude_columns, database):
    """
    Transforms the submission table dataframe:
       - Renames all the columns
       - Casts columns to the correct data types
       - Joins the dataframe with the reporting header

        Input Parameters:
            :param hc                      : Hive context
            :param df                      : Intermediary submission table dataframe
            :param header                  : Final Reporting Header dataframe
            :param submission              : submission value from the Json config file
            :param columns_to_add          : Columns to be added to the intermediary submission table dataframe
            :param database                : Database name (dev/uat/live)
            :param submission_exclude_columns : Columns which needs to be removed after joining with the Reporting Header dataframe

        Return Parameters:
            :param df                      : Final submission table dataframe, which is fit to be written to the submission table



    """
    submission_table = submission['table']
    log.info('Beginning transformation for table ' + submission_table)
    add_unique_id = False

    # Transforms xml tag structure
    df = cast_columns(df, submission['columns_to_cast'])
    df = rename_columns(df, submission['columns_to_rename'])

    # Joins with reporting header
    df = add_column_to_dataframe(df, TMP_JOIN, 1)
    df = df.join(header, df.tmp_join == header.tmp_join)

    exclude_columns = submission_exclude_columns.split(COMMA)
    if columns_to_add:
        if TBL.UNIQUE_ID in columns_to_add[0]:
            exclude_columns.append(TBL.UNIQUE_ID)
            add_unique_id = True

    exclude_columns.append(TMP_JOIN)
    df = df.select([col for col in df.columns if col not in exclude_columns])

    if add_unique_id:
        df = add_hashed_column_to_dataframe(df, TBL.UNIQUE_ID, *df.columns)

    df = reorder_columns_according_to_table(hc, df, get_table_name(database, submission_table), fail_on_schema=False)

    return df
