import sys
from functools import reduce
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark_llap import HIVE_WAREHOUSE_CONNECTOR

from etl_framework.common.constants.date_formats import ISO_8601_UTC, TR_ISO_FORMAT
from etl_framework.common.constants.data_types import spark_data_types
from etl_framework.common.utils.utils_spark import df_schemas_match, df_has_columns, is_table_exists, \
    mapping_inputs_unique, \
    mapping_sources_exist_in_dataframe, mapping_structure_is_valid, blank_as_null
from etl_framework.common.utils.util_functions import not_empty, not_none, compose_functions, strftime
from etl_framework.common.data_access.utils_hive import table_has_partitions, drop_partitions, get_table_partitions
from app_logger import get_logger

class_logger = get_logger("BOE-CoreSpark")


def read_from_table(hive_warehouse_session, database, table, predicate=None, columns=None):
    """
    Reads and returns a DataFrame based on a Hive table after applying a set of validations on error and warning
    cases

    - :param hive_warehouse_session: the current hive session
    - :param database: Database name to query
    - :param table: Table name to query
    - :param predicate: Pyspark predicate to to select a extraction delta
    - :param columns: Text list columns to extract from the Hive table
    - :return: DataFrame of the given input parameters (i.e., HiveContext, Database, Table and Where filtering)
    """

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """

        return (
                not_none(param=hive_warehouse_session) and
                not_none(param=database) and
                not_none(param=table) and
                not_empty(param=table) and
                not_empty(param=database) and
                is_table_exists(hive_warehouse_session, database, table)
        )

    def retrieve_table():
        """
        Creates DataFrame based on input variables for a given where condition and assesses warning conditions

        - :return: DataFrame of the given input parameters (i.e., HiveContext, Database, Table and Where filtering)
        """

        # Create DataFrame based on Hive table
        df = hive_warehouse_session.table(database + "." + table)

        if predicate is not None:
            df = df.filter(predicate)

        if columns is not None:
            if df_has_columns(df=df, columns=columns):
                df = df.select(columns)
            else:
                sys.exit("core_spark.read_from_table: column mismatch")

        return df

    return (
        retrieve_table()
        if validate_inputs()
        else sys.exit("core_spark.read_from_table: invalid arguments")
    )


def exclude_columns(df, exclude_cols):
    """
        Exclude columns from dataframe
        :param df: dataframe
        :param exclude_cols: column list to exclude
        :return: modified dataframe
        """
    keep_columns = filter(lambda col: col not in exclude_cols, df.columns)
    df_modified = df.select(keep_columns)
    return df_modified


def insert_into_table(hive_warehouse_session, database, table, df, partition_list=None, skip_drop_partitions=False):
    """
    Appends data from a DataFrame into a Hive table.

    - :param hive_warehouse_session: [HiveWarehouseSession] the current session
    - :param database: Database name to query
    - :param table: Table name to query
    - :param df: DataFrame to insert into Hive table
    - :param partition_list: List of partitions to drop before load
    - :param skip_drop_partitions: Flag to skip drop partition segment
    - :return: None. Method inserts into a Hive table
    """

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """

        return (
                not_none(param=hive_warehouse_session) and
                not_none(param=database) and
                not_none(param=table) and
                not_none(param=df) and
                not_empty(param=table) and
                not_empty(param=database) and
                is_table_exists(hive_warehouse_session=hive_warehouse_session, database=database, table=table) and
                df_schemas_match(df1=df, df2=hive_warehouse_session.table(database + "." + table))
        )

    def insert_data_into_table():
        """
        Appends data from a DataFrame into a Hive table.

        """
        hive_warehouse_session.setDatabase(database)

        if table_has_partitions(hive_warehouse_session=hive_warehouse_session,
                                database=database,
                                table=table):
            # Get table partitions for both drop partitions and insertion statements
            partitions = get_table_partitions(hive_warehouse_session=hive_warehouse_session,
                                              database=database,
                                              table=table)

            print "***" + str(partitions)

            if partition_list is not None and not skip_drop_partitions:
                # Drop partitions if they exist
                drop_partitions(hive_warehouse_session=hive_warehouse_session,
                                database=database,
                                table=table,
                                partition_list=partition_list)

            class_logger.info("ACTION: Writing into table %s.%s" % (database, table))
            (df.write.format(HIVE_WAREHOUSE_CONNECTOR)
             .mode("append")
             .option("table", table)
             .option("partition", ",".join(partitions))
             .save())

        else:
            # Insert data from DataFrame without partitions
            class_logger.info("ACTION: Writing into table %s.%s" % (database, table))
            (df.write.format(HIVE_WAREHOUSE_CONNECTOR)
             .mode("append")
             .option("table", table)
             .save())

    if validate_inputs():
        insert_data_into_table()
    else:
        sys.exit("core_spark.insert_into_table: invalid arguments")


def map_df_to_schema(df, mapping):
    """
    Alters a DataFrame schema by mapping a set of input columns to the desired schema

    - :param df: Source DataFrame to alter schema
    - :param mapping: Dictionary with column mappings
    - :return: Input DataFrame with altered schema
    """

    def add_null_columns(df_input):
        """
        Returns a new DataFrame with added null columns for every unmapped target column (i.e., all target columns
        that don't have values for a source key)
        """
        return reduce(
            lambda acc, elem:
            (
                acc.withColumn(elem['target'], F.lit(None)) if len(elem['source']) == 0 else acc
            ),
            mapping,
            df_input
        )

    def individual_cast_data_type(acc, elem):
        if elem['data_type'] == "Timestamp":
            date_op = strftime(inputcol=elem['target'], inputformat=ISO_8601_UTC, outputformat=TR_ISO_FORMAT)
            return acc.withColumn(elem['target'], date_op.cast(spark_data_types[elem['data_type']]))
        else:
            return acc.withColumn(elem['target'], F.col(elem['target']).cast(spark_data_types[elem['data_type']]))

    def cast_data_types(df_input):
        """
        Identifies Timestamp type columns and applies the TR_ISO_FORMAT
        """
        return reduce(
            individual_cast_data_type, mapping, df_input
        )

    def update_column_names(df_input):
        """
        Returns a DataFrame with updated column names for all columns that have both a source and target value
        """
        return reduce(
            lambda acc, elem:
            (
                acc.withColumnRenamed("_".join(elem['source']), elem['target'])
                if len(elem['source']) != 0
                else acc
            ),
            mapping,
            df_input
        )

    def order_and_filter_columns(df_input):
        """
        Return a DataFrame with given ordering (based on mapping order) and filtering (based on target / source mapping
        configurations)
        """
        return df_input.select([d['target'] for d in mapping])

    def coalesce_columns(df_input):
        """
        Given a list of source columns (found in element 'source'), where an empty String is considered Null, the first
        column with values must be selected and added into a new column called "_" + source_column_name.
        After creating the new column, all columns used during the coalesce sequence are removed.
        The method only applies in cases where the mapping input has more than one source column element.
        """
        d = reduce(
            lambda acc, elem:
            (
                acc.withColumn("_".join(elem['source']), F.coalesce(*[blank_as_null(F.col(x)) for x in elem['source']]))
                if len(elem['source']) > 1
                else acc
            ),
            mapping,
            df_input
        )

        # Remove coalesced columns to avoid name conflicts
        d = reduce(DataFrame.drop,
                   sum((xs['source'] for xs in mapping if len(xs['source']) > 1), []),
                   d)

        return d

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """
        return (
                not_none(param=df) and
                not_none(param=mapping) and
                mapping_structure_is_valid(mapping=mapping) and
                mapping_sources_exist_in_dataframe(df=df, mapping=mapping) and
                mapping_inputs_unique(mapping=mapping)
        )

    def apply_mapping():
        """
        Applies mapping rules to DataFrame based on mappings. Process consists of:
        - Adding Null columns
        - Update source columns
        - Order and Filter columns
        - Create RDD with defined StrucType schema

        Note: A pypsark schema is composed of a triplet (name, data type, nullable)
        The later is a boolean that indicates if the column can be NULL
        Currently there is available functionality to cast columns with all three properties
        To use this functionality with Date/Timestamp columns the following steps are needed:
            - cast all columns except dates and timestamps (the later to string type)
            - apply mappings
            - cast all date/ts columns

        - :return: Input DataFrame with altered schema
        """

        operations = [
            cast_data_types,
            order_and_filter_columns,
            update_column_names,
            add_null_columns,
            coalesce_columns
        ]

        return compose_functions(*operations)(df)

    return (
        apply_mapping()
        if validate_inputs()
        else sys.exit("core_spark.map_df_to_schema: invalid arguments")
    )


def select_on_df_by_schema(df, schema):
    """
    Reorder the input dataframe 'df' with the columns order dictated by the 'schema'
    Note that the schema can consist of just a subset of the original df

    - :param df: Source DataFrame
    - :param schema: Schema/columns to request from df
    - :return: Subset of dataframe
    """
    original = set(df.schema.fields)

    if not set(schema.fields).issubset(original):
        excess = set(schema.fields) - original
        class_logger.info(df.schema)
        class_logger.info(schema)
        for field in excess:
            class_logger.info(field)
        raise SystemExit("core_spark.select_on_df_by_schema: Schema is not a subset of the original df")

    df = df.select(*[f.name for f in schema.fields])
    return df
