import pyspark.sql.types as T

from app.common.constants.constants import HIVE_CSV_FORMAT, HIVE_ORC_FORMAT


def create_database(hc, database):
    """
    Creates a database in hive if it does not already exist.
    :param hc: The hive context.
    :param database: The name of the database.
    """
    #hc.createDatabase(database, True)
    hc.executeUpdate("CREATE DATABASE IF NOT EXISTS {0}".format(database))


def create_table(hc, database, data_table, file_format=HIVE_ORC_FORMAT):
    """
    Creates a table in a specified hive database if it does not already exist.
    :param hc: The hive context.
    :param database: The name of the database.
    :param data_table: The schema of the table to create.
    :param file_format: The file format of the table to create.
    """

    sql = _generate_table_creation_sql(database, data_table, file_format)
    hc.sql(sql)


def create_partitioned_table(hc, database, data_table, partition_list, file_format=HIVE_ORC_FORMAT):
    """
    Creates a partitioned table in a specified hive database if it does not already exist.
    :param hc: The hive context.
    :param database: The name of the database.
    :param data_table:  The schema of the table to create.
    :param partition_list:  The list of StructFields to be used as partition
    :param file_format: The file format of the table to create
    :return:
    """
    sql = _generate_partitioned_table_creation_sql(database, data_table, partition_list, file_format)
    hc.sql(sql)


def drop_database(hc, database):
    """
    Drops a hive database in cascade mode if it exists.

    - WARNING - All tables in the specified database will be dropped too!

    :param hc: The hive context.
    :param database: The name of the database.
    """
    hc.dropDatabase(database, True, True)
    #hc.sql("DROP DATABASE IF EXISTS {0} CASCADE".format(database))


def _generate_table_creation_sql(database_name, data_table, file_format):
    """
    Generates the HQL to create a table matching the schema of the provided data table.
    :param database_name: The name of the database.
    :param data_table: The DataTable containing the table name and schema.
    :param file_format: The file format of the table to create.
    :return: The HQL to create the table.
    """

    fields = map(lambda f: _map_to_tuple(f), data_table.schema.fields)
    fields_sql = ", ".join(map(lambda s: "{0} {1}".format(s[0], s[1]), fields))
    format_sql = _get_format_sql(file_format)

    sql = """
    CREATE TABLE IF NOT EXISTS {0}.{1} ({2}) {3}
    """.format(database_name, data_table.table_name, fields_sql, format_sql)

    return sql


def _map_to_tuple(field):
    """
    Extracts the table name and HQL type from the schema field.
    :param field: The field from the schema.
    :return: A tuple of the table name and HQL type.
    """

    type = _convert_datatype_to_hql_type(field.dataType)
    name = field.name

    return name, type


def _convert_datatype_to_hql_type(dataType):
    """
    Converts a PySpark DataType to the correct HQL string syntax.
    :param dataType: The DataType.
    :return: A string containing the HQL representation.
    """

    if isinstance(dataType, T.StringType):
        return "STRING"
    elif isinstance(dataType, T.IntegerType):
        return "INT"
    elif isinstance(dataType, T.TimestampType):
        return "TIMESTAMP"
    else:
        raise ValueError("Mapping not configured for PySpark type: {0}".format(dataType))


def _get_format_sql(file_format):
    """
    Returns the HQL for setting the table format. Note that when using CSV format on the workbench, PySpark does not
    filter out headers correctly, even when the table properties are correctly set.
    :param file_format: The file format string to create.
    :return: The format part of an HQL string.
    """

    if file_format == HIVE_CSV_FORMAT:
        return """
            ROW FORMAT SERDE
                'org.apache.hadoop.hive.serde2.OpenCSVSerde'
            WITH SERDEPROPERTIES (
                'quoteChar'='\"',
                'separatorChar'=',')
            STORED AS INPUTFORMAT
                'org.apache.hadoop.mapred.TextInputFormat'
            OUTPUTFORMAT
                'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
            TBLPROPERTIES (
                'skip.header.line.count'='0')"""
    elif file_format == HIVE_ORC_FORMAT:
        return """
            ROW FORMAT SERDE
                'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
            STORED AS INPUTFORMAT
                'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
            OUTPUTFORMAT
                'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
            TBLPROPERTIES (
                'orc.compress'='SNAPPY')"""


def _generate_partitioned_table_creation_sql(database, data_table, partition_list, file_format):
    """
    Returns a string with the HQL Statement for the creation of a partitioned table.

    :param database: Database
    :param data_table: The DataTable containing the table name and schema.
    :param file_format: The file format of the table to create.
    :return: The HQL to create the table.
    :return:
    """
    partition_fields = map(lambda f: _map_to_tuple(f), filter(lambda x: x in partition_list, data_table.schema.fields))
    partitions_sql = ", ".join(map(lambda s: "{0} {1}".format(s[0], s[1]), partition_fields))

    column_fields = map(lambda f: _map_to_tuple(f), filter(lambda x: x not in partition_list, data_table.schema.fields))
    columns_sql = ", ".join(map(lambda s: "{0} {1}".format(s[0], s[1]), column_fields))

    file_format = _get_format_sql(file_format)
    sql = """CREATE TABLE IF NOT EXISTS %s.%s (%s) PARTITIONED BY (%s) %s""" % (
        database, data_table.table_name, columns_sql, partitions_sql, file_format)

    return sql
