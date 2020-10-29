import logging
from datetime import datetime
from pyspark.sql import functions as F

from app.common.constants.date_formats import DATE_FORMAT
from app.constants.operators import COMMA
from app.common.utils.utils_spark import get_spark_sql_data_type


def add_column_to_dataframe(df, column_name, column_value):
    """
    Function to add a column to a dataframe

    :param df: Dataframe to add the new column
    :param column_name: Column name
    :param column_value: Column value
    :return: Dataframe with the new column
    """
    logging.info("Adding column %s to dataframe with value %s" % (column_name, column_value))
    df = df.withColumn(column_name, F.lit(column_value))
    return df


def add_time_column_to_dataframe(df, column_name, date_format=DATE_FORMAT, timestamp_type=False):
    """
    Adds a new column (with the current time) to a dataframe
    :param df: dataframe to which time column is added
    :param column_name: The name of the new column
    :param date_format: Date format
    :param timestamp_type: If true, returns a column with timestamp datatype
    :return: df
    """
    now = datetime.now()
    return add_column_to_dataframe(df=df, column_name=column_name,
                                   column_value=now.strftime(date_format)) if not timestamp_type else df.withColumn(
        column_name, F.current_timestamp())


def move_spark_columns_to_first_place(df, columns_to_move):
    """
    Function to move a list of columns from a dataframe to the beginning

    :param df: Dataframe
    :param columns_to_move: List of columns to Move
    :return: Dataframe with the new order
    """
    columns = [col for col in df.columns if col not in columns_to_move]
    return df.select(columns_to_move + columns)


def dataframe_column_has_value(df, col, value):
    """
    Function to check if a dataframe has a value on a given column
    :param df: Dataframe
    :param col: Column to check
    :param value: The value to check
    :return: True if exists value, False otherwise
    """
    return not df.filter(df[col] == value).rdd.isEmpty()


def get_columns_from_table_missing_from_dataframe(dataframe, hws, table):
    """
    Method to get the column names and types of those columns that exist in the hive table but not in the dataframe.
    :param dataframe: Dataframe that might have missing columns.
    :param hc: The sql context of the spark application.
    :param table: The Hive table.
    :return: A list of tuples with the column name and respective type.
    """
    dataframe_from_table = hws.table(table)
    columns_in_table_not_in_dataframe = [elem for elem in dataframe_from_table.columns if elem not in dataframe.columns]
    columns_names_and_types_of_table = map(lambda field: (field.name, field.dataType),
                                           dataframe_from_table.select(
                                               columns_in_table_not_in_dataframe).schema.fields)
    return columns_names_and_types_of_table


def add_hashed_column_to_dataframe(df, column_name, *columns):
    """
    Function to add a column with a 32 character hashed value based on the values of other columns concatenated.

    :param df: DataFrame
    :param column_name: Name of the column
    :return: Dataframe
    """
    return df.withColumn(column_name, F.md5(F.concat(*columns)))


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
    logging.info('Started casting columns')
    col_and_type_tuple_list = map(lambda elem: elem.split(character_delimiter), col_and_type_list)
    col_and_type_tuple_list = filter(lambda x: x[0] in dataframe.columns, col_and_type_tuple_list)

    def get_datatype(column):
        return get_spark_sql_data_type(column, decimal_precision=decimal_precision, decimal_scale=decimal_scale)

    return reduce(
        lambda df, col: df.withColumn(col[0], df[col[0]].cast(get_datatype(col[1]))), col_and_type_tuple_list,
        dataframe)


def add_column_with_regex(df, column_name, value, regex, regex_group_number=0):
    """
    Adds a new column with based on a regex pattern

    :param df: Dataframe
    :param column_name: The new column name
    :param value: The column to extract the value from
    :param regex: The regex pattern
    :param regex_group_number: The index of the output of the regex
    :return: Dataframe with new column
    """
    return add_column_to_dataframe(df, column_name, F.regexp_extract(value, regex, regex_group_number))


def is_column_null(df, column_name):
    """
    Checks if all the rows of a column have null values
    :param df: Dataframe
    :param column_name: Column to check
    :return: True if all rows are null, false otherwise
    """
    return df.where(F.col(column_name).isNotNull()).rdd.isEmpty()


def add_columns_from_other_dataframe(df1, df2, columns_to_get):
    """
    Joins the :param columns_to_get from a dataframe to another. This function should be used whenever there is no
    columns to join and all the rows from :df2 should be added to :df1.

    To guarantee that all the rows are added, a temporary column with the same value is added to both the dataframes
    to perform the join.

    :param df1: First Dataframe
    :param df2: Second Dataframe
    :param columns_to_get: list of columns to get from the second dataframe
    :return:
    """
    tmp = 'tmp'

    df1 = df1.withColumn(tmp, F.lit(1))
    df2 = df2.select(columns_to_get).withColumn(tmp, F.lit(1))

    columns = [col for col in df1.columns if col != tmp] + columns_to_get

    return df1.join(df2, [tmp]).select(columns)


def is_dataframe_non_empty(df):
    """
    To check if dataframe is empty or not
    :param df: Dataframe to check
    :return: False if dataframe is empty otherwise True
    """
    return bool(df.head(1))


def compare_row_count(df1, df2):
    """
            Compares the row count of records in the input dataframes and returns False if the count does not match else True
            :param df1 : First dataframe to compare
            :param df2 : Second dataframe to compare
            :return: Boolean
            """
    return df1.count() == df2.count()
