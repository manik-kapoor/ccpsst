import re
import subprocess

from etl_framework.common.constants.constants import HDFS, DFS, HIVE_CSV_FORMAT
from etl_framework.common.constants.hdfs_constants import hdfs, dfs, move_file, rm_flag
from etl_framework.common.constants.operators import COMMA
from etl_framework.common.data_access.utils_hdfs import execute_hdfs_command, add_export_hadoop_conf_dir_to_cmd
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs, execute_terminal_command
from etl_framework.common.utils.util_functions import log
from etl_framework.common.utils.utils_spark import get_spark_sql_data_type
from pyspark.sql import functions as F

from app.common.constants import regex_constants as regex
from app.common.constants.constants import SKIPTRASH


def extract_ccp_identity_from_filename(submission_file_name):
    """
    :param submission_file_name: Name of the current submission file under processing
    :return: ccp_from_filename_dict, Dictionary of values to uniquely identify a CCP
    """
    ccp_from_filename_dict = {
        'CCP_LEI': re.search(regex.CCPLEI_REGEX, submission_file_name).groups()[0],
        'REFERENCE': re.findall(regex.REFERENCE_REGEX, submission_file_name)[0],
        'DATASET_NAME': '' if re.search(regex.DATASET_REGEX, submission_file_name) is None else
        re.search(regex.DATASET_REGEX, submission_file_name).groups()[0],
        'VERSION': int(re.search(regex.VERSION_REGEX, submission_file_name).groups()[0])
    }

    return ccp_from_filename_dict


def cast_columns(dataframe, col_and_type_list, character_delimiter=COMMA, decimal_precision=38, decimal_scale=2):
    """
    Method to cast columns in a dataframe. It should receive a list with string elements separated by the
    character_delimiter argument. If the list contains elements that aren't part of the dataframe columns those are
    ignored.

    >>> df = sql_context.createDataFrame([('1','2020-01-01')],['col_1','col_2'])
    >>> df = cast_columns(df, ['col_1,integer','col_2,date'])

    :param dataframe: The dataframe with the columns to cast.
    :param col_and_type_list: A list of strings, each string contains the column name and the new type
        separated by a certain character, normally a comma.
    :param character_delimiter Delimiter to use on split. Comma by default.
    :param decimal_precision: Precision Value if needed to cast to decimal
    :param decimal_scale: Decimal Scale if needed to cast to decimal
    :return: The dataframe with the columns cast.
    """
    log.info('Started casting columns')
    col_and_type_tuple_list = map(lambda elem: elem.split(character_delimiter), col_and_type_list)
    col_and_type_tuple_list = filter(lambda x: x[0] in dataframe.columns, col_and_type_tuple_list)

    def get_datatype(column):
        return get_spark_sql_data_type(column, decimal_precision=decimal_precision, decimal_scale=decimal_scale)

    return reduce(
        lambda df, col: df.withColumn(col[0], df[col[0]].cast(get_datatype(col[1]))), col_and_type_tuple_list,
        dataframe)


def file_exists(absolute_file_path):
    """
    Function to check if a file exists in HDFS
    :param absolute_file_path: Absolute file path
    """
    list_directory = '-ls'
    arguments = [HDFS, DFS, list_directory, absolute_file_path]
    return execute_hdfs_command(arguments)


def remove_file_except_given(abs_hdfs_path):
    """
    Function to remove all files from HDFS location except given file
    @param abs_hdfs_path: absolute HDFS path for file
    """
    hdfs_path = abs_hdfs_path + '/../'
    file_name = abs_hdfs_path.split('/')[-1]
    cmd = 'hdfs dfs -ls ' + hdfs_path + ' | grep -v ' + file_name + ' | awk \'{print $8}\''
    files = subprocess.check_output(cmd, shell=True).strip().split('\n')
    for filePath in files:
        remove_file_from_hdfs(filePath)


def list_hdfs_files_absolute_path(parent_dir):
    """
    To list absolute path of all files within given hdfs dir
    @param parent_dir: given hdfs parent folder
    @return: list of all files within given folder with their absolute path
    """
    cmd = 'hdfs dfs -ls ' + parent_dir + ' |  awk \'{print $8}\''
    cmd = add_export_hadoop_conf_dir_to_cmd(cmd=cmd)
    files = subprocess.check_output(cmd, shell=True).strip().split('\n')
    return files


def rename_hdfs_file(old_file_location, new_file_location):
    """
    Method that moves the input file to an hdfs directory only if it exists.

    - :param old_file_location: The file to rename.
    - :param new_file_location: The renamed file.
    - :return: True if the file was renamed, False if not.
    """
    log.info("Renaming file " + old_file_location + " to hdfs path " + new_file_location)
    return execute_terminal_command(
        commands=[hdfs, dfs, move_file, old_file_location, new_file_location])


def get_last_available_date(df, date_column):
    """
    To provide last available date value within dataframe date column
    @param df: dataframe to check for
    @param date_column: column to check date for
    @return: last available date as string
    """
    last_avail_date = str(df.sort(F.col(date_column).desc()).first()[date_column]).split(" ")[0]
    log.info("Last available date is - " + last_avail_date)
    return last_avail_date


def read_xml_as_dataframe_top_n(hws, file_path, limit):
    """
    Reads XML file as text file with top rows as a dataframe.
    Uses an option rowTag to specify from which tag should the XML be parsed

    :param hws: HiveWarehouseSession
    :param file_path: Path to the XML File
    :param limit: read no of records
    :return: Dataframe
    """
    return hws.session().read.format(HIVE_CSV_FORMAT).load(file_path).limit(limit)


def remove_file_from_hdfs_with_skiptrash(hdfs_file_location):
    """
    Method to remove file from HDFS with skiptrash.

    - :param hdfs_file_location: The file in hdfs.
    - :return: True if the file was removed, False if not.
    """
    log.info("Removing " + hdfs_file_location + " from hdfs")
    return execute_terminal_command(commands=[hdfs, dfs, rm_flag, SKIPTRASH, hdfs_file_location])


def add_hashed_column_with_null_values_to_dataframe(df, column_name, *columns):
    """
    Function to add a column with a 32 character hashed value based on the values of other columns concatenated.

    :param df: DataFrame
    :param column_name: Name of the column
    :return: Dataframe
    """
    return df.withColumn(column_name, F.md5(F.concat_ws("", *columns)))

