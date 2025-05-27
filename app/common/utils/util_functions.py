import re
from functools import reduce

from etl_framework.common.constants.constants import HIVE_CSV_FORMAT
from etl_framework.common.constants.operators import COMMA
from etl_framework.common.utils.util_functions import log
from etl_framework.common.utils.utils_spark import get_spark_sql_data_type
from pyspark.sql import functions as F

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

    df = sql_context.createDataFrame([('1','2020-01-01')],['col_1','col_2'])
    df = cast_columns(df, ['col_1,integer','col_2,date'])

    :param dataframe: The dataframe with the columns to cast.
    :param col_and_type_list: A list of strings, each string contains the column name and the new type
                              separated by a certain character, normally a comma.
    :param character_delimiter Delimiter to use on split. Comma by default.
    :param decimal_precision: Precision Value if needed to cast to decimal
    :param decimal_scale: Decimal Scale if needed to cast to decimal
    :return: The dataframe with the columns cast.
    """
    log.info('Started casting columns')
    col_and_type_tuple_list = list(map(lambda elem: elem.split(character_delimiter), col_and_type_list))
    col_and_type_tuple_list = list(filter(lambda x: x[0] in dataframe.columns, col_and_type_tuple_list))

    def get_datatype(column):
        return get_spark_sql_data_type(column, decimal_precision=decimal_precision, decimal_scale=decimal_scale)

    return reduce(
        lambda df, col: df.withColumn(col[0], df[col[0]].cast(get_datatype(col[1]))), col_and_type_tuple_list,
        dataframe)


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


def add_hashed_column_with_null_values_to_dataframe(df, column_name, *columns):
    """
    Function to add a column with a 32 character hashed value based on the values of other columns concatenated.

    :param df: DataFrame
    :param column_name: Name of the column
    :return: Dataframe
    """
    return df.withColumn(column_name, F.md5(F.concat_ws("", *columns)))
