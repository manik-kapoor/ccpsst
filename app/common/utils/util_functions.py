import os
import re

from etl_framework.common.constants.constants import HDFS, DFS
from etl_framework.common.data_access.utils_hdfs import execute_hdfs_command
from etl_framework.common.utils.util_functions import log
from etl_framework.common.utils.utils_spark import get_spark_sql_data_type
from etl_framework.common.constants.operators import COMMA

from app.common.constants import regex_constants as regex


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


def is_file_in_zip(zip_file, file_extension, folder=None):
    """
    Method that checks if a certain type of file exists inside the zip file
    :param zip_file: The zip file object
    :param file_extension: Type of file to find inside the zip file
    :param folder: Optional parameter to check a specific folder within the zip file
    :return: True if file_extension is inside the zip file False if not
    """
    log.info("Checking if file is inside zip file.")
    if folder:
        return any(file_extension in x for x in filter(lambda x: folder in x, zip_file.namelist()))
    else:
        return any(file_extension in x for x in zip_file.namelist())
