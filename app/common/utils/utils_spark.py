import random
import time
import re
import pyspark
from collections import namedtuple
from itertools import chain
from datetime import datetime

from pyspark.sql import functions as F
from etl_framework.common.constants.date_formats import BEDROCK_MASTER_FORMAT, ISO_8601_UTC, DATE_FORMAT
from app.constants.operators import COMMA
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql.functions import explode, input_file_name, from_unixtime, unix_timestamp, regexp_extract, \
    concat, concat_ws, split, regexp_replace, monotonically_increasing_id, when
from pyspark.sql.types import StringType, DoubleType, StructType
from pyspark.sql.utils import AnalysisException
from pyspark_llap import HiveWarehouseSession, HIVE_WAREHOUSE_CONNECTOR

from util_functions import not_none, not_empty, get_list_of_values_from_string
from utils_collections import has_element_dictionary_key
from etl_framework.common.data_access.utils_paths import delete_local_directory
from etl_framework.common.constants.data_types import spark_data_types as data_types
from app_logger import get_logger

mappings_expected_keys = sorted(['source', 'target', 'data_type', 'is_nullable'])
class_logger = get_logger("BOE-UtilsSpark")


def initialize_spark_hive_warehouse_session(app_name):
    """
    Custom initialization for the Spark Context

    - :param app_name: The name of the Spark Application.
    - :return: The Hive Warehouse Session instance
    """
    class_logger.debug("Initializing Spark Context for application %s" % app_name)

    spark_session = SparkSession.builder \
        .appName(app_name) \
        .config("hive.exec.dynamic.partition", "true") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
        .config("spark.sql.orc.impl", "native") \
        .config("spark.sql.hive.convertMetastoreOrc", "true") \
        .config("spark.sql.hive.llap", "true") \
        .enableHiveSupport() \
        .getOrCreate()

    hive_warehouse_session = HiveWarehouseSession.session(spark_session).build()

    return hive_warehouse_session


def is_schema_the_same(first_dataframe, second_dataframe):
    """
    Method to check if the schemas of two dataframes are the same. If the difference of the schemas returns an empty
    Set, then the schemas are equal.

    - :param first_dataframe: The first Dataframe to compare
    - :param second_dataframe: The second Dataframe to compare
    - :return: True if the schemas of the two dataframes are equal
    """
    class_logger.info("Comparing schemas of two dataframes")
    return not set(first_dataframe.schema.fields).difference(set(second_dataframe.schema.fields))


def drop_columns(dataframe, columns):
    """
    Method to drop columns of a dataframe.

    - :param dataframe: Dataframe to drop columns of.
    - :param columns: The columns to drop.
    - :return: The dataframe with the columns dropped.
    """
    class_logger.debug("Dropping columns " + str(columns) + " from Dataframe")
    return reduce(lambda df, elem: df.drop(elem) if elem in df.columns else df, columns, dataframe)


def explode_columns(dataframe, columns):
    """
    Method to explode columns in dataframe, the exploded column will have the same name as the exploded one.
    It will only explode the column if the column is of array type and if the column exists in the dataframe.

    - :param dataframe: Dataframe to explode columns from.
    - :param columns: Columns to explode.
    - :return: The dataframe with exploded columns.
    """
    class_logger.debug("Exploding columns " + str(columns) + " from Dataframe")
    return reduce(
        lambda df, column: df.withColumn(column, explode(column)) if is_column_of_type(df,
                                                                                       column) and column in df.columns else df,
        columns, dataframe)


def remove_characters_from_columns(dataframe, pattern="[:.]", repl=""):
    """
    Method to remove certain special characters from the dataframe.

    - :param repl: Replacement string for the special characters.
    - :param pattern: Pattern to replace.
    - :param dataframe: Dataframe with the columns that need to be replaced.
    - :return: The dataframe with the columns renamed.
    """
    class_logger.debug("Removing characters  " + pattern + " from columns")
    return reduce(lambda df, col: df.withColumnRenamed(col, re.sub(pattern, repl, col)), dataframe.columns, dataframe)


def add_filename_column(dataframe, filename="file_name"):
    """
    Method to add a column with the filename to the dataframe.

    - :param dataframe: The dataframe to add the column to.
    - :return: The dataframe with the filename columns.
    """
    class_logger.info("Adding filename column to dataframe")
    print ("*** " + filename)
    return dataframe.withColumn("path", input_file_name()).withColumn(filename,
                                                                      regexp_extract("path", "[\w-]+\.[\w]+$", 0)).drop(
        "path")


def add_timestamp_column(dataframe, column_name="insert_date", with_time=0, date_format=False):
    """
    Method to add a column with a timestamp, either formatted or not.

    - :param dataframe: The dataframe to add the timestamp column to.
    - :param column_name: The name of the timestamp column.
    - :param with_time: An optional argument that if different than zero will be used as the time value to use in the
    column.
    - :return: A tuple with the dataframe with the new timestamp column and the time value that was used.
    """
    class_logger.info("Adding timestamp column to dataframe")
    current_time = time.time() if with_time == 0 else with_time
    return dataframe.withColumn(column_name,
                                from_unixtime(F.lit(current_time)) if date_format else F.lit(current_time)), current_time


def convert_column_string_to_date_format(dataframe, column, date_format):
    """
    Method to convert a column of string format to date.

    - :param dataframe: Dataframe with the date column in string format.
    - :param column: The date column name.
    - :param date_format: The date format to use in the value.
    - :return: The dataframe with the column in date format.
    """
    class_logger.debug(
        "Converting date in string format to date format, in column " + column + " and with date format " + date_format)
    return dataframe.withColumn(column, from_unixtime(unix_timestamp(column, date_format)))


def rename_columns(dataframe, old_new_columns_list):
    """
    Method to rename columns in a dataframe.

    e.g. old_new_columns_list = ['old_name,new_name','old_col_name,new_col_name']

    - :param dataframe: The dataframe with the columns to rename.
    - :param old_new_columns: A list of strings, each string contains the old name and the new name of the column.
    separated by a certain character, normally a comma.
    - :return: The dataframe with the columns renamed.
    """
    class_logger.info("Renaming columns according to config file")
    old_new_columns_tuple_list = get_list_of_values_from_string(old_new_columns_list)
    return reduce(lambda df, old_and_new_column_name: df.withColumnRenamed(old_and_new_column_name[0],
                                                                           old_and_new_column_name[1]) if
    old_and_new_column_name[0] in df.columns else df,
                  old_new_columns_tuple_list, dataframe)


def reorder_columns(dataframe, old_new_columns):
    """
    Method to reorder the columns of a dataframe.

    - :param dataframe: The dataframe to reorder the columns of.
    - :param old_new_columns: A list of strings, each string contains the old name and the new name of the column
    separated by a certain character, normally a comma.
    - :return: The dataframe with the columns reordered.
    """
    class_logger.info("Reordering columns according to config file")
    old_new_columns_tuple_list = get_list_of_values_from_string(old_new_columns)
    new_column_names_index = 1
    column_order_list = [columns_tuple[new_column_names_index] for columns_tuple in old_new_columns_tuple_list]
    return dataframe.select(column_order_list)


def add_optional_columns(dataframe, optional_columns):
    """
    Method to add columns that might not exist in the dataframe, they are only added if they do not exist.

    - :param dataframe: Dataframe to add the columns to.
    - :param optional_columns: A list of optional columns that might not exist.
    - :return: Dataframe with the optional columns added.
    """
    class_logger.debug("Adding optional columns " + " ".join(optional_columns))
    return reduce(lambda df, optional_column:
                  df.withColumn(optional_column, F.lit("")) if optional_column not in df.columns else df,
                  optional_columns,
                  dataframe)


def change_column_value_according_to_regex(dataframe, column_name="filename",
                                           pattern="NCA[A-Z]{2}_DATISR_CSDR9_[A-Z]{2}-[A-Z0-9]{1,20}-(\d{4})-Q[1-4]_[0-9]+(_[0-9]+)?.xml",
                                           regex_group_number=0,
                                           new_column_name=""):
    """
    Method to change the filename column according to a certain pattern.

    - :param new_column_name: String to be used as the new column name, default is empty, if so it won't be used.
    - :param regex_group_number: Which group to extract from the pattern.
    - :param pattern: Pattern to extract.
    - :param dataframe: Dataframe with the column to be changed.
    - :param column_name: The column name of the filename column.
    - :return: The dataframe with the new column value.
    """
    class_logger.info("Change name column value")

    return dataframe.withColumn(new_column_name if new_column_name else column_name,
                                regexp_extract(column_name, pattern, regex_group_number))


def reorder_columns_from_list(dataframe, order_columns):
    """
    Method to reorder the columns of a dataframe where order columns need to be the last columns. Useful when there is
    a need to make sure that some columns are the last ones for example when partitioning.

    - :param dataframe: The dataframe with the columns to be reordered.
    - :param order_columns: The list of columns to select in the last place.
    - :return: The dataframe with columns reordered.
    """
    class_logger.debug("Reordering columns according to order columns " + ", ".join(order_columns))
    dataframe_columns_without_order_columns = [col for col in dataframe.columns if col not in order_columns]
    return dataframe.select(dataframe_columns_without_order_columns + order_columns)


def concat_columns_names_and_values(dataframe, concat_cols, char="="):
    """
    Method to concat column names with its values, it is used in the consume zone.

    - :param dataframe: The dataframe to concat.
    - :param concat_cols: The column names that need to be concatenated with its values.
    - :param char: The character to be used to separate the column name from the value.
    - :return: The dataframe with the column names concatenated with its values.
    """
    class_logger.info("Concatenating columns names with correspondent values")
    return reduce(lambda df, column: df.withColumn(column, concat(F.lit(column + char), F.col(column))), concat_cols,
                  dataframe)


def merge_values_into_single_column(dataframe, columns_to_merge, merged_column_name="merged", char_separator=","):
    """
    Method to merge several columns into one.

    - :param dataframe: The dataframe to merge the columns of.
    - :param columns_to_merge: A list column names to use in the merge.
    - :param merged_column_name: The name of the merged column.
    - :param char_separator: The separator to be used between the several column values.
    - :return: The dataframe with the merged column.
    """
    class_logger.info("Merging values from columns into single column")
    column_list = map(F.col, columns_to_merge)
    dataframe_columns_not_to_merge = [column for column in dataframe.columns if column not in columns_to_merge]
    return dataframe.withColumn(merged_column_name, concat_ws(char_separator, *column_list)).select(
        dataframe_columns_not_to_merge + [merged_column_name])


def split_column_values_by_char(dataframe, column_name="merged", char_separator=","):
    """
    Method to split column values into an array.

    - :param dataframe: The dataframe to split.
    - :param column_name: The column to split.
    - :param char_separator: The character being used to separate the values.
    - :return: The dataframe with the splitted column.
    """
    class_logger.info("Splitting column values by character")
    return dataframe.withColumn(column_name, split(dataframe[column_name], char_separator))


def split_into_columns(dataframe, resulting_columns, column_name="merged", resulting_types=[StringType(), DoubleType()],
                       char_separator="="):
    """
    Method to split an array column of a dataframe into different columns.

    - :param dataframe: Dataframe to split the columns of.
    - :param resulting_columns: The list of column names for the new columns.
    - :param column_name: The column name with the merged values.
    - :param resulting_types: The resulting types of the new columns.
    - :param char_separator: The character being used to separate the columns.
    - :return: The dataframe with the new columns.
    """
    columns_and_index = zip(resulting_columns, range(len(resulting_columns)))
    dataframe_with_array_values = split_column_values_by_char(dataframe, column_name, char_separator)
    splitted_dataframe = reduce(
        lambda df, col_and_index: df.withColumn(col_and_index[0], df[column_name].getItem(col_and_index[1])),
        columns_and_index, dataframe_with_array_values).drop(column_name)
    return cast_columns_to_correct_types(splitted_dataframe, resulting_columns, resulting_types)


def cast_columns_to_correct_types(dataframe, columns, types):
    """
    Method to cast dataframe columns to a specific type.

    - :param dataframe: The dataframe to use.
    - :param columns: A list of the column names to cast.
    - :param types: The corresponding types.
    - :return: The dataframe with the columns casted.
    """
    class_logger.debug("Casting columns %s to types %s" % (columns, str(types)))
    columns_and_types = zip(columns, types)
    return reduce(lambda df, col_and_type: df.withColumn(col_and_type[0], df[col_and_type[0]].cast(col_and_type[1])),
                  columns_and_types, dataframe)


def replace_text_from_column_value(dataframe, column="filename", regex="_([0-9]+)_", replacement="_"):
    """
    Method to replace text value from a dataframe column value.

    - :param dataframe: The dataframe with the column and value to replace.
    - :param column: The column name.
    - :param regex: The regex to search.
    - :param replacement: The replacement string.
    - :return: The dataframe with the value replaced in the column.
    """
    class_logger.debug("Replacing text in column " + column + " using regex " + regex + "and replacing with " + replacement)
    return dataframe.withColumn(column, regexp_replace(dataframe[column], regex, replacement))


def checkpoint_dataframe(spark_context, dataframe, checkpoint_directory, delete_directory=False):
    """
    Method to locally checkpoint a dataframe with the option to delete the checkpoint directory before checkpoint.

    - :param spark_context: The spark context of the spark application.
    - :param dataframe: The dataframe to checkpoint.
    - :param checkpoint_directory: The local checkpoint directory.
    - :param delete_directory: A boolean to check if the directory is to be deleted or not before checkpoint.
    - :return: A named tuple with the rdd and schema of what was checkpointed.
    """
    delete_local_directory(checkpoint_directory) if delete_directory else None
    class_logger.debug("Marking data for checkpoint in " + checkpoint_directory)
    spark_context.setCheckpointDir(checkpoint_directory)
    dataframe.rdd.checkpoint()
    CheckpointRDD = namedtuple("CheckpointRDD", "rdd schema")
    return CheckpointRDD(dataframe.rdd, dataframe.schema)


def union_different_schema_dataframes_with_null_columns(dataframe1, dataframe2):
    """
    Method that drops columns if they are all null before doing the union of dataframes with different schemas.

    - :param dataframe1: The first dataframe.
    - :param dataframe2: The second dataframe
    - :return: The unioned dataframe.
    """
    null_columns_dataframe1 = map(lambda column: (column, is_column_null(dataframe=dataframe1, column=column)),
                                  dataframe1.columns)

    null_columns_names_dataframe1 = [elem[0] for elem in null_columns_dataframe1 if elem[1]]

    null_columns_dataframe2 = map(lambda column: (column, is_column_null(dataframe=dataframe2, column=column)),
                                  dataframe2.columns)

    null_columns_names_dataframe2 = [elem[0] for elem in null_columns_dataframe2 if elem[1]]

    new_dataframe1 = drop_columns(dataframe=dataframe1, columns=null_columns_names_dataframe1)
    new_dataframe2 = drop_columns(dataframe=dataframe2, columns=null_columns_names_dataframe2)
    return union_different_schema_dataframes(dataframe1=new_dataframe1, dataframe2=new_dataframe2)


def union_different_schema_dataframes(dataframe1, dataframe2, null_value=None):
    """
    Method to union essentially different dataframes. It does this by getting the columns and types of the two
    dataframes and adds what is missing to each one, and at the end it unions both of them.

    - :param dataframe1: The first dataframe.
    - :param dataframe2: The second dataframe.
    - :param null_value: The value for those columns that do not exist in each dataframe.
    - :return: The unioned dataframe.
    """
    class_logger.info("Unioning dataframes that might have different columns")
    columns_in_first_not_in_second = [elem for elem in dataframe1.columns if elem not in dataframe2.columns]
    columns_in_second_not_in_first = [elem for elem in dataframe2.columns if elem not in dataframe1.columns]
    columns_names_and_types_in_first_not_in_second = map(lambda field: (field.name, field.dataType),
                                                         dataframe1.select(
                                                             columns_in_first_not_in_second).schema.fields)

    columns_names_and_types_in_second_not_in_first = map(lambda field: (field.name, field.dataType),
                                                         dataframe2.select(
                                                             columns_in_second_not_in_first).schema.fields)

    common_columns = [elem for elem in dataframe1.columns if elem in dataframe2.columns]

    dataframe1_with_all_columns = reduce(
        lambda dataframe, name_and_type: dataframe.withColumn(name_and_type[0], F.lit(null_value).cast(name_and_type[1])),
        columns_names_and_types_in_second_not_in_first, dataframe1)

    dataframe2_with_all_columns = reduce(
        lambda dataframe, name_and_type: dataframe.withColumn(name_and_type[0], F.lit(null_value).cast(name_and_type[1])),
        columns_names_and_types_in_first_not_in_second, dataframe2)

    return dataframe1_with_all_columns.select(
        common_columns + columns_in_first_not_in_second + columns_in_second_not_in_first).unionAll(
        dataframe2_with_all_columns.select(
            common_columns + columns_in_first_not_in_second + columns_in_second_not_in_first))


def is_column_of_type(dataframe, column, pyspark_type=pyspark.sql.types.ArrayType):
    """
    Method that verifies if a certain column is of a certain type.

    - :param dataframe: The dataframe to check.
    - :param column: The column name.
    - :param type: The type to check, with ArrayType as the default value.
    - :return: True of column is of type or False if not.
    """
    class_logger.debug("Checking if column " + column + " in dataframe is of type " + str(pyspark_type))
    return type(dataframe.select(column).schema.fields[0].dataType) is pyspark_type


def rename_flattened_columns(dataframe, char_sep="_",
                             expected_column_names={}):
    """
    Method to rename flattened columns. If name of column is a_b_c this method will rename it to just c and
    depending on what is in the dict expected_column_names it can change it to something else, for instance if
    expected_column_names is {"c": "value"} column c will have value as its name.

    - :param dataframe: The dataframe with the flattened columns to be renamed.
    - :param char_sep: The character that was used to create the flattened column names.
    - :param expected_column_names: A dictionary of column names that need to be changed to something else.
    - :return: The dataframe with the flattened columns renamed.
    """
    class_logger.info("Rename columns of flattened dataframe")
    renamed_columns = map(
        lambda column_name:
        (column_name,
         column_name.split(char_sep)[-1] if column_name.split(char_sep)[-1] not in expected_column_names else
         expected_column_names[column_name.split(char_sep)[-1]]),
        dataframe.columns)

    return reduce(lambda df, old_new_col_name: df.withColumnRenamed(old_new_col_name[0], old_new_col_name[1]),
                  renamed_columns, dataframe)


def reorder_columns_according_to_table(hive_warehouse_session, dataframe, table, null_value=None, fail_on_schema=True):
    """
    Method to reorder the columns of a dataframe according to a Hive table, this is done to avoid any issue in writing
    to Hive. If fail on schema is false then the method will add missing columns to the dataframe with null_value
    if any column is missing.

    - :param fail_on_schema: Boolean parameter to specify if method should fail on schema or not.
    - :param null_value: The value to add to the missing columns.
    - :param sparkSession: The sql context of the spark application.
    - :param dataframe: The dataframe to reorder.
    - :param table: The Hive table to use.
    - :return: The dataframe with columns reordered.
    """
    class_logger.info("Reordering columns according to table")

    table_columns = hive_warehouse_session.table(table).columns

    columns_names_and_types_of_table = get_columns_from_table_missing_from_dataframe(hive_warehouse_session=hive_warehouse_session,
                                                      dataframe=dataframe,
                                                      table=table) if not fail_on_schema else None

    return dataframe.select(table_columns) if not columns_names_and_types_of_table else reduce(
            lambda df, name_and_type: df.withColumn(name_and_type[0], F.lit(null_value).cast(name_and_type[1])),
                            columns_names_and_types_of_table, dataframe).select(table_columns)


def get_columns_for_table(hive_warehouse_session, table):
    """
    Returns a list of column names in the specified table.
    :param hive_warehouse_session: the currently active connection to Hive
    :param table: table name
    :return: list of columns
    """
    class_logger.info("Retrieving column names for table: " + table)

    parts = table.split(".")

    if len(parts) == 2:
        hive_warehouse_session.setDatabase(parts[0])

        table = parts[1]

    table_schema = hive_warehouse_session.describeTable(table)

    cols = [(c["col_name"], c["data_type"]) for c in table_schema.collect()]

    class_logger.info("Columns: " + str(cols))

    return cols


def get_columns_from_table_missing_from_dataframe(dataframe, hive_warehouse_session, table):
    """
    Method to get the column names and types of those columns that exist in the hive table but not in the dataframe.

    - :param dataframe: Dataframe that might have missing columns.
    - :param sql_context: The sql context of the spark application.
    - :param table: The Hive table.
    - :return: A list of tuples with the column name and respective type.
    """
    dataframe_from_table = hive_warehouse_session.table(table)
    columns_in_table_not_in_dataframe = [elem for elem in dataframe_from_table.columns if elem not in dataframe.columns]
    columns_names_and_types_of_table = map(lambda field: (field.name, field.dataType),
                                           dataframe_from_table.select(
                                               columns_in_table_not_in_dataframe).schema.fields)
    return columns_names_and_types_of_table


def concat_column_values_into_one(dataframe, columns, merged_column_named, column_value_char_sep=","):
    """
    Method to concat values of columns into one single column.

    - :param dataframe: The dataframe where the columns to concat are.
    - :param columns: The columns to merge.
    - :param merged_column_named: The name of the merged column.
    - :param column_value_char_sep: The separator to be used to separate the values.
    - :return: The dataframe with the new column of merged values.
    """
    class_logger.debug("Concatenating values from columns " + ",".join(columns) + " into column " + merged_column_named)
    return dataframe.withColumn(merged_column_named, concat_ws(column_value_char_sep, *columns))


def has_column(dataframe, column):
    """
    Method to check if a column (even nested) exists in a dataframe.

    - :param dataframe: The dataframe to check in.
    - :param column: The column name, if nested it must be a string with the columns separated by '.' like a.b.c
    - :return: True if the column exists false if not.
    """
    class_logger.debug("Checking if dataframe has column - %s" % column)
    try:
        dataframe[column]
        return True
    except AnalysisException:
        return False


def is_table_exists(hive_warehouse_session, database, table):
    """
    Method to check if a hive table exists.

    - :param hive_warehouse_session: The current hive session.
    - :param database: The database where the table is.
    - :param table: The table to check.
    - :return: True if the table exists or False if not.
    """
    class_logger.debug("Checking if table " + table + " exists in database " + database)

    if not database:
        return 0

    hive_warehouse_session.setDatabase(database)

    tables = hive_warehouse_session.showTables()

    return tables.filter(tables.tab_name == table).count() == 1


def get_dataframe_from_table(hive_warehouse_session,database ,table):
    """
    Method to get a dataframe from a Hive table.

    - :param hive_warehouse_session The current Hive session of the application.
    - :param table: The Hive table.
    - :param database: The database where the Hive table is.
    - :return: The dataframe representation of the Hive table.
    """
    class_logger.debug("Getting dataframe from " + database + "." + table)

    database_table = database + "." + table if database else table
    
    return hive_warehouse_session.table(database_table) \
        if is_table_exists(hive_warehouse_session, database, table) \
        else create_empty_dataframe_with_schema(hive_warehouse_session.session(),
                                                schema=StructType([]))


def join_with_table(dataframe, hive_warehouse_session, sc, left_field_to_join, right_field_to_join, fields_to_get, table,
                    type_of_join, rename_old_new_columns=[]):
    """
    Method to join with Hive table.

    - :param dataframe: Dataframe to join with Hive table.
    - :param hive_warehouse_session: The hive session of the application.
    - :param sc: The spark context of the application.
    - :param left_field_to_join: The name of the column in the dataframe to use in the join.
    - :param right_field_to_join: The name of the column in the Hive table to use in the join.
    - :param fields_to_get: Which fields to select from the Hive table.
    - :param table: The name of the Hive table.
    - :param type_of_join: The type of join to use.
    - :param rename_old_new_columns: A tuple with the old and new column names to change the dataframe.
    - :return: The dataframe joined with the Hive table.
    """
    class_logger.debug("Joining dataframe with reference data from " + table)

    table_name_parts = table.split(".")

    database_and_table = ("", table_name_parts[0]) \
        if len(table_name_parts) < 2 \
        else tuple(table_name_parts)

    empty_dataframe = hive_warehouse_session.session().createDataFrame(sc.emptyRDD(), StructType([]))

    random_number = str(random.randint(1, 101))

    new_right_field_to_join_name = right_field_to_join + random_number
    
    if is_table_exists(hive_warehouse_session, 
                       database_and_table[0], 
                       database_and_table[1]):

        dataframe_from_table = get_dataframe_from_table(hive_warehouse_session, 
                                                        database_and_table[0],
                                                        database_and_table[1]) \
                               .withColumnRenamed(right_field_to_join,
                                                  new_right_field_to_join_name) 
    else:
        dataframe_from_table = empty_dataframe

    dataframe_with_needed_fields = dataframe_from_table.select([new_right_field_to_join_name] + fields_to_get)
    dataframe_with_new_data = dataframe.join(dataframe_with_needed_fields,
                                             dataframe[left_field_to_join] == dataframe_with_needed_fields[
                                                 new_right_field_to_join_name],
                                             type_of_join)

    dataframe_with_new_data_without_extra_column = dataframe_with_new_data.drop(new_right_field_to_join_name)

    return dataframe_with_new_data_without_extra_column if not rename_old_new_columns else rename_columns(
        dataframe=dataframe_with_new_data_without_extra_column,
        old_new_columns_list=rename_old_new_columns)


def create_empty_dataframe_with_schema(sparkSession, schema):
    """
    Method that creates an empty dataframe with the provided schema.

    - :param sparkSession: The SQL Context.
    - :param schema: The dataframe schema.
    - :return: The empty dataframe with the provided schema.
    """
    return sparkSession.createDataFrame([], schema)


def lowercase_columns(dataframe):
    """
    Method to lowercase all the columns existing in a dataframe because of hive.

    - :param dataframe: The dataframe with the columns to lowercase.
    - :return: The dataframe with the new column names.
    """
    return reduce(lambda acc, column: acc.withColumnRenamed(column, column.lower()), dataframe.columns, dataframe)


def simple_save_as_table(dataframe, table):
    """
    Method to save a dataframe into a table overwriting its contents.

    - :param dataframe: The dataframe to write.
    - :param table: The database and table to write into in database.table format.
    """
    class_logger.debug("Saving dataframe as table %s" % table)
    dataframe.write \
        .format(HIVE_WAREHOUSE_CONNECTOR) \
        .mode("append") \
        .option("table", table) \
        .save()


def is_column_null(dataframe, column):
    """
    Method to check if a column has null values.

    - :param dataframe: The dataframe to check.
    - :param column: The column to check.
    - :return: The count of null values in the column.
    """
    return dataframe.where(F.col(column).isNotNull()).rdd.isEmpty()


def salt_column(column, sep=''):
    """
    Method that adds random data as a suffix to the input `col`.
    Returns an string column with the new logic

    `sep` is the string to use as a separator, e.g. col + sep + salt

    We compute the hash based on `col` concatenated with an integer that is guaranteed to be unique throughout the data set.

    >>> df = sparkSession.createDataFrame([(0, 'ID0'), (1, 'ID2'), (2, 'ID0'), (3, 'ID1')], ['index', 'id'])
    >>> df = sparkSession.createDataFrame([(0, 'ID0'), (1, 'ID2'), (2, 'ID0'), (3, 'ID1')], ['index', 'id'])
    >>> df.show()
    +-----+---+
    | index | id |
    +-----+---+
    | 0 | ID0 |
    | 1 | ID2 |
    | 2 | ID0 |
    | 3 | ID1 |
    +-----+---+
    >>> df2 = df.withColumn('id', salt_column(column='id'))
    >>> df2.sort('id').show()
    +-----+--------------------+
    |index|                  id|
    +-----+--------------------+
    |    2|ID068defa6e315e62...|
    |    0|ID083ab9fb78995f2...|
    |    3|ID1a9727997291822...|
    |    1|ID2ee85ac0533215d...|
    +-----+--------------------+

    - :param column: The column to add the random data to.
    - :param sep: The string to use before the unique value.
    - :return: The concatenation operation that appends a unique value to a string.
    """
    class_logger.debug("Adding unique id to column with prefix %s" % sep)
    unique = concat(F.col(column), monotonically_increasing_id())
    return concat_ws(sep, F.col(column), unique)


def add_unique_column(token=''):
    """
    Method that creates a column that contains random values.
    This can work as a watermark to identify random values

    >>> token = '<TOKEN>'
    >>> op = add_unique_column(token=token)
    >>> df.withColumn('rand', op).show()
    .+---+----+--------------------+
    | id|name|                rand|
    +---+----+--------------------+
    |  0| Bob|<TOKEN>06de179159...|
    |  1| Sue|<TOKEN>991789120b...|
    |  2| Tom|<TOKEN>07f13393c3...|
    +---+----+--------------------+

    - :param token: Token is a prefix to post-add to the hash function output.
    - :return: The concatenation operation that appends a unique value to a string.
    """
    class_logger.debug("Adding unique column with prefix %s" % token)
    unique = monotonically_increasing_id().cast(StringType())
    return concat(F.lit(token), unique)


def blank_as_null(column):
    """
    Method that converts every empty string in column 'column' to 'None'

    >>> data = [(0, 'A'), (1, ''), (2, 'B'), (3, None)]
    >>> df = sparkSession.createDataFrame(data, ['id', 'string'])
    +---+------+
    | id|string|
    +---+------+
    |  0|     A|
    |  1|      |
    |  2|     B|
    |  3|  null|
    +---+------+
    >>> string_op = blank_as_null('string')
    >>> df.withColumn('res', string_op)
    +---+------+----+
    | id|string| res|
    +---+------+----+
    |  0|     A|   A|
    |  1|      |null|
    |  2|     B|   B|
    |  3|  null|null|
    +---+------+----+
    
    - :param column: The column to check for nulls.
    - :return: The operation that will convert empty strings to nulls in a column.
    """
    spark_column = F.col(column) if isinstance(column, basestring) else column
    return when(spark_column != "", spark_column).otherwise(None)


def df_has_columns(df, columns):
    """
    Validates that all columns exist on a target Data Frame
    
    - :param df: The dataframe to be checked.
    - :param columns: The column to check for in dataframe.
    - :return: True if columns exist in dataframe, otherwise False.
    """

    if set(columns).issubset(set(df.schema.names)):
        return True
    else:
        class_logger.error("Error: DataFrame with the ["
                           + ", ".join(df.schema.names)
                           + "] schema should contain all columns ["
                           + ",".join(columns)
                           + "]")

        return False


def get_spark_sql_data_type(type, decimal_precision=38, decimal_scale=12):
    """
    Method that given a type will return a specific Spark SQL Type.

    - :param decimal_scale: The decimal scale for the decimal type.
    - :param decimal_precision: The decimal precision for the decimal type.
    - :param type: The type, Binary, Boolean, etc.
    - :return:
    """
    type = type.lower()
    data_types = {
        'binary': T.BinaryType(),
        'boolean': T.BooleanType(),
        'date': T.DateType(),
        'decimal': T.DecimalType(decimal_precision, decimal_scale),
        'integer': T.IntegerType(),
        'long': T.LongType(),
        'numeric': T.NumericType(),
        'string': T.StringType(),
        'timestamp': T.TimestampType()
    }
    return data_types[type]


def add_static_column(dataframe, col_name, col_val, null_check_column_name):
    """
    Method to add a static column to dataframe - all rows will have same value.

    Due to limitations of Spark 1.6 and the validations imposed by the etl framework on schema matching of tables,
    need to pass in a column that you know will always be populated, such as a key column or a partition column - this
    is the null_check_column_name param. This also needs to be a string type column.

    - :param dataframe: The dataframe to add the column to.
    - :param col_name: The name of the column.
    - :param col_val: The value to be added to the column.
    - :param null_check_column_name: If <NEVER> column exists all the values in the static column will be null.
    - :return: The dataframe with the static column.
    """
    class_logger.info("Adding static column to dataframe")
    condition = when(F.col(null_check_column_name) != '<NEVER>', F.lit(col_val)).otherwise(F.lit(None))

    class_logger.debug("Adding static column %s with value %s if condition is true" % (col_name, col_val))
    return dataframe.withColumn(col_name, condition)




def df_schemas_match(df1, df2):
    """
    Checks if two DataFrames have the same schema

    - :param df1: First DataFrame to compare schemas
    - :param df2: Second DataFrame to compare schemas
    - :return: True if schemas match and false if no match
    """
    if df1.schema == df2.schema:
        return True
    else:
        class_logger.error('Different columns among schemas')
        for f1, f2 in zip(df1.schema.fields, df2.schema.fields):
            if f1 != f2:
                class_logger.error("%s <> %s" % (f1, f2))
        class_logger.error("Error: DataFrame schemas should match on "
                           + ". DataFrame1 = ["
                           + ", ".join(df1.schema.names)
                           + "] | DataFrame2 = ["
                           + ", ".join(df2.schema.names)
                           + "]")

        return False


def mapping_structure_is_valid(mapping):
    """
    Checks if mapping input has a correct structure and values. Validation process is divided in:
    - Validating that is not None or Empty
    - Validating it has the correct keys
    - Validating that values are within specifics of each key
        - target -> Not None and not empty
        - data_type -> Not None, not empty and with valid data type
        - is_nullable -> Not None and a Boolean

    - :param mapping: Mapping file to check
    - :return: True if mapping is valid and false if not
    """

    def validate_source(val):
        if (
            not_none(param=val) and
            isinstance(val, list)
        ):
            return True
        else:
            print("Error: Mapping [is_nullable] is None or invalid.")
            return False

    def validate_target(val):
        if (
            not_none(param=val) and
            not_empty(param=val)
        ):
            return True
        else:
            print("Error: Mapping [target] is empty or None.")
            return False

    def validate_data_type(val):
        if (
            not_none(param=val) and
            not_empty(param=val) and
            has_element_dictionary_key(dictionary=data_types, element=val)
        ):
            return True
        else:
            print("Error: Mapping [data_type] is empty, None or invalid.")
            return False

    def validate_is_nullable(val):
        if (
            not_none(param=val) and
            isinstance(val, bool)
        ):
            return True
        else:
            print("Error: Mapping [is_nullable] is None or invalid.")
            return False

    def validate_input():
        if mapping is not None and not len(mapping) == 0:
            return True
        else:
            print("Error: Mapping input is empty or None.")
            return False

    def validate_structure():
        if all([set(x.keys()) == set(mappings_expected_keys) for x in mapping]):
            return True
        else:
            print("Error: Mapping structure key does not match expected.")
            return False

    return (validate_input() 
        and validate_structure() 
        and all(chain(
                (validate_source(m['source']) for m in mapping),
                (validate_target(m['target']) for m in mapping),
                (validate_data_type(m['data_type']) for m in mapping),
                (validate_is_nullable(m['is_nullable']) for m in mapping))))


def mapping_sources_exist_in_dataframe(df, mapping):
    """
    Checks if all source columns referenced in the mapping exist in the target DataFrame

    - :param df: Target DataFrame
    - :param mapping: Mapping file
    - :return: True if all source columns exist DataFrame and false if not
    """

    map_schema = set(sum([d['source'] for d in mapping if len(d['source']) != 0], []))
    df_schema = set(df.schema.names)

    if map_schema.issubset(df_schema):
        return True
    else:
        print("Error: DataFrame schema ["
              + ", ".join(df.schema.names)
              + "] does not match with mapping schema ["
              + ", ".join(sum([d['source'] for d in mapping if len(d['source']) != 0], []))
              + "]")

        return False


def mapping_inputs_unique(mapping):
    """
    Checks if source and target columns in mappings have any duplicate values

    - :param mapping: Mapping file
    - :return: True if both source and target don't have any duplicate values and false if not
    """

    def validate_source():
        """
        Check if source columns have duplicated values
        """
        if len(source) != len(set(source)):
            print("Error: Mapping has duplicates on source column values."
                  + "Values = ["
                  + ", ".join(source)
                  + "]")
            return False
        else:
            return True

    def validate_target():
        """
        Check if target columns have duplicated values
        """
        if len(target) != len(set(target)):
            print("Error: Mapping has duplicates on target column values."
                  + "Values = ["
                  + ", ".join(target)
                  + "]")

            return False
        else:
            return True

    # Initiate variables
    source = sum([d['source'] for d in mapping if len(d['source']) != 0], [])
    target = [d['target'] for d in mapping if len(d['target']) != 0]

    return all([
        validate_source(),
        validate_target()
    ])


def strftime(inputcol, inputformat, outputformat):
    """
    The method strftime() parses a string representing a time according to a format.

    Returns a new dataframe column that converts a time string 'inputcol'
    with given pattern 'inputformat' to a sql.types.DateType column with the
    desired format 'outputformat'

    >> df = sqlContext.createDataFrame([('2018-01-01',), ('2018-02-03',)], ['date'])
    >> df.show()
    +----------+
    |  date_str|
    +----------+
    |2018-01-01|
    |2018-02-03|
    +----------+
    >> date_op = strftime(inputcol='date_str', inputformat='yyyy-MM-dd', outputformat='yyyy/MM/dd')
    >> res = df.withColumn('date', date_op)
    +----------+----------+
    |  date_str|      date|
    +----------+----------+
    |2018-01-01|2018/01/01|
    |2018-02-03|2018/02/03|
    +----------+----------+

    - :param inputcol: name of the column in the dataframe
    - :param inputformat: the input format of the dates
    - :param outputformat: the output format of the dates once processed
    - :return: Spark operation which can be applied against dataframe
    """
    col = F.col(inputcol) if isinstance(inputcol, basestring) else inputcol
    operation = F.from_unixtime(F.unix_timestamp(col, inputformat), outputformat)
    return operation


def convert_bedrock_date_to_iso(df, column):
    """
    Cast Bedrock Watermark Timestamp format to ISO 8601
    The BR WM format is not easily parsed due to the timezone format being applied
    i.e. 'yyyy-mm-ddhh:mm:ss.ssssss +/-hh:mm.'

    - :param df: (DEPRECATED) dataframe to be altered
    - :param column: name of the column in the dataframe
    - :return: Spark operation which can be applied against dataframe
    """
    pattern = "([\+\-])(\d{2}):(\d{2})"
    replacement = "$1$2$3"
    cleaned = F.regexp_replace(F.col(column), pattern, replacement)
    convert_op = strftime(cleaned, inputformat=BEDROCK_MASTER_FORMAT, outputformat=ISO_8601_UTC)
    return convert_op.cast(T.TimestampType())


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


def add_column_to_dataframe(df, column_name, column_value):
    """
    Function to add a column to a dataframe

    :param df: Dataframe to add the new column
    :param column_name: Column name
    :param column_value: Column value
    :return: Dataframe with the new column
    """
    class_logger.info("Adding column %s to dataframe with value %s" % (column_name, column_value))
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
    class_logger.info('Started casting columns')
    col_and_type_tuple_list = map(lambda elem: elem.split(character_delimiter), col_and_type_list)
    col_and_type_tuple_list = filter(lambda x: x[0] in dataframe.columns, col_and_type_tuple_list)

    def get_datatype(column):
        return get_spark_sql_data_type(column, decimal_precision=decimal_precision, decimal_scale=decimal_scale)

    return reduce(
        lambda df, col: df.withColumn(col[0], df[col[0]].cast(get_datatype(col[1]))), col_and_type_tuple_list,
        dataframe)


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