from itertools import dropwhile
import re
import logging
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark_llap import HIVE_WAREHOUSE_CONNECTOR

from pyspark.sql.session import SparkSession

from etl_framework.common.utils.utils_collections import cartesian_product_over_dictionary, order_by_key, \
    combine_elements_by_key
from etl_framework.common.utils.utils_spark import is_table_exists
from etl_framework.common.utils.app_logger import get_logger

class_logger = get_logger("BOE-UtilsHive")
log = logging.getLogger("Execution")


def write_dataframe_to_hive_table(df, database_name, table_name, write_mode, partitions=None, cache_df=False):
    """
    Writes a dataframe to a table in hive.
    :param df: The dataframe.
    :param database_name: The name of the target database in hive.
    :param table_name: The name of the target tables in hive.
    :param write_mode: Whether to overwrite or append to the tables.
    :param partitions: List of Partitions
    :param cache_df: cache dataframe in the memory
    :return:
    """
    class_logger.info('Writing dataframe into table %s' % table_name)
    if cache_df:
        log.info("caching table cached_{0}_{1}".format(database_name, table_name))
        df.cache().createOrReplaceTempView("cached_{0}_{1}".format(database_name, table_name))
    if partitions:
        df.write.save(format=HIVE_WAREHOUSE_CONNECTOR,
                      mode=write_mode,
                      partitionBy=partitions,
                      table=get_table_name(database_name, table_name))
    else:
        df.write.save(format=HIVE_WAREHOUSE_CONNECTOR,
                      mode=write_mode,
                      table=get_table_name(database_name, table_name))


def read_dataframe_from_hive_table(hc, database_name, table_name, columns=None, read_cached_version=False):
    """
    Reads a dataframe from a table in hive.
    :param hc: The hive context.
    :param database_name: The name of the target database in hive.
    :param table_name: The name of the target table in hive.
    :param columns: Columns to select. If None, returns a dataframe with all the columns
    :param read_cached_version: read cached data frame, name is prefixed with cached_ for the original table name
    :return:
    """
    if read_cached_version:
        log.info("Reading cached table cached_{0}_{1}".format(database_name, table_name))
        return SparkSession.builder.enableHiveSupport().getOrCreate().table(
            "cached_{0}_{1}".format(database_name, table_name)).select(
            columns) if columns else SparkSession.builder.enableHiveSupport().getOrCreate().table(
            "cached_{0}_{1}".format(database_name, table_name))
    else:
        log.info("Reading table {0}_{1}".format(database_name, table_name))
        return hc.table(get_table_name(database_name, table_name)).select(columns) if columns else hc.table(
            get_table_name(database_name, table_name))


def get_table_name(database_name, table_name):
    """
    Gets the fully qualified table name.
    :param database_name: A database name.
    :param table_name: A table name.
    :return: The fully qualified table name.
    """

    return "{0}.{1}".format(database_name, table_name)


def database_exists(database, hc):
    """
    :param database: database which existence is to be verified
    :param hc: HiveContext
    :return: True if exists. False otherwise
    """
    databases = hc.execute("SHOW DATABASES")
    return not databases.filter(F.col('result') == database).rdd.isEmpty()


def create_recover_partitions_msck_cmd(database, table):
    """
    Method to create a recover partitions HQL statement.
    Hive stores a list of partitions for each table in its metastore.
    If, however, new partitions are directly added to HDFS (say by using hadoop fs -put command)
    or removed from HDFS, the metastore (and hence Hive)
    will not be aware of these changes to partition information unless the user runs
    ALTER TABLE table_name ADD/DROP PARTITION commands on each of the newly added or
    removed partitions, respectively.
    However, users can run a metastore check command with the repair table option:
    `MSCK [REPAIR] TABLE table_name [ADD/DROP/SYNC PARTITIONS];`

    - :param database: The Hive database to use.
    - :param table: The Hive table to use.
    - :return: The hql statement to recover partitions.
    """
    class_logger.info("Creating recover partitions statement")
    properties = get_hive_properties()
    cmd = properties + ['MSCK REPAIR TABLE %s.%s;' % (database, table)]
    class_logger.debug("Recover partitions statement is %s" % cmd)
    return cmd


def generate_partition_statements(partition_list, table_partitions):
    """
    Method that generates list of a partition statements given a pipeline partition list and
    a ordered list of a table's partitions.

    Input:
        partition_list = {'2018-10-10': 'date', 'cme': 'file_type', '2018-10-11': 'date'}
        table_partitions = ['file_type', 'date']

    Output = [
        "file_type='cme', date='2018-10-10'",
        "file_type='cme', date='2018-10-11'"
        ]

    - :param partition_list: A list of partitions values and names.
    - :param table_partitions: An ordered list of the partitions in a table.
    - :return: A list of partitions in the format partition_name=partition_value.
    """
    class_logger.info("Generating partition statements")
    xs = cartesian_product_over_dictionary(
        xs=order_by_key(
            xs=combine_elements_by_key(dict_element=partition_list),
            ys=table_partitions
        )
    )

    partition_statements = [", ".join([col + "='" + val + "'" for col, val in x]) for x in xs]
    class_logger.debug("Partition statements are %s" % partition_statements)
    return partition_statements


def append_missing_partitions(partition_statements, table_partitions):
    """
    Method that appends to a list of partition statements any missing partitions from a table

    Input:
        partition_statements = ["date='2018-10-10'", "date='2018-10-11'"]
        table_partitions = ['date', 'file']

    Output = ["date='2018-10-10', file", "date='2018-10-11', file"]
        The missing partition 'file' was added for each partition statement

    - :param partition_statements: A list of partitions in the format partition_name=partition_value.
    - :param table_partitions: A list of partitions that are not in the list of the partition statements.
    - :return: A new list of partitions statements with the missing partitions.
    """
    class_logger.info("Appending missing partitions to partition statements")
    all_partitions = [reduce(lambda acc, x: acc if x in s else acc + ", " + x, table_partitions, s) for s in
                      partition_statements]
    class_logger.debug("The new partition statements are %s" % all_partitions)
    return all_partitions


def to_spark_column_list(column_names):
    """
    Method that converts a string representing a column to a pypsark.sql.Column
    Does nothing if already in the desired format

    Normalizes an argument that can be a single spark column or a list of them

    - :param column_names: The names of the columns.
    - :return: The list of col objects
    """
    l = column_names if isinstance(column_names, list) else [column_names]
    return [F.col(i) if isinstance(i, basestring) else i for i in l]


def window_rank_by_partition(partition_by, order_by, mode='ascending'):
    """
    Method that ranks each line of a dataframe segregated by the 'partition_by' column(s)
    'order_by' defines the column by which each group is to be ordered.

    If more fine grained control is needed, a list of pairs: [(col, mode)] can also be passed
    in this scenario, the 'mode' argument is ignored.

    >>> data = [('A', 100), ('B', 10), ('C', 120), ('A', 10), ('A', 200), ('B', 120), (None, 0)]
    >>> df = hive_context.createDataFrame(data, ['id', 'value'])
    +----+-----+
    |  id|value|
    +----+-----+
    |   A|  100|
    |   B|   10|
    |   C|  120|
    |   A|   10|
    |   A|  200|
    |   B|  120|
    |null|    0|
    +----+-----+
    >>> window_op = window_rank_by_partition(partition_by='id', order_by='value', mode='ascending')
    >>> df.withColumn(window_rank_by_partition, window_op)
    +----+-----+----+
    |  id|value|rank|
    +----+-----+----+
    |   A|  200|   1|
    |   A|  100|   2|
    |   A|   10|   3|
    |   B|  120|   1|
    |   B|   10|   2|
    |   C|  120|   1|
    |null|    0|   1|
    +----+-----+----+

    - :param partition_by: The partition columns to rank over.
    - :param order_by: Columns to order by.
    - :param mode: Sort mode.
    - :return: Column object with the rank operation.
    """
    class_logger.info("Window ranking by partition")
    partcols = to_spark_column_list(partition_by)
    ordercols = to_spark_column_list(order_by)

    fine_grained = all([isinstance(order_by, list), isinstance(order_by[0], tuple)])

    if fine_grained:
        w = Window.partitionBy(
            *partcols
        ).orderBy(
            *[c.desc() if mode.startswith('desc') else c.asc() for c, mode in ordercols]
        )
    elif mode == 'descending':
        w = Window.partitionBy(*partcols).orderBy(*[c.desc() for c in ordercols])
    else:
        w = Window.partitionBy(*partcols).orderBy(*[c.asc() for c in ordercols])

    return F.row_number().over(w).alias('rank')


def window_precise_rank_by_partition(partition_by, order_by):
    """
    Method that rank each line of a dataframe segregated by the 'partition_by' column(s)
    window_rank_by_partitions version of 'rank' provides a more fine grained control over the sorting mechanism

    'order_by' defines the column by which each group is to be ordered
    a list of pairs: [(col, mode)] is expected
    in this scenario, the 'mode' argument is ignored
    >>> data = [('A', 110, 120), ('A', 110, 110), ('A', 100, 120), ('A', 100, 130)]
    >>> df = hive_context.createDataFrame(data, ['id', 'val1', 'val2'])
    +---+----+----+
    | id|val1|val2|
    +---+----+----+
    |  A| 110| 120|
    |  A| 110| 110|
    |  A| 100| 120|
    |  A| 100| 130|
    +---+----+----+
    >>> window_op = window_precise_rank_by_partition(partition_by='id', order_by=[('val1', 'asc'), ('val2', 'desc')]))
    >>> df.withColumn(window_precise_rank_by_partition, window_op)
    +---window_rank_by_partition-+----+----+
    | id|val1|val2|rank|
    +---+----+----+----+
    |  A| 100| 130|   1|
    |  A| 100| 120|   2|
    |  A| 110| 120|   3|
    |  A| 110| 110|   4|
    +---+----+----+----+
    - :param partition_by: The partition columns to rank over.
    - :param order_by: Columns to order by.
    - :return: Column object with the rank operation.
    """
    class_logger.info("Window precise ranking by partition")
    partcols = to_spark_column_list(partition_by)
    ordercols = zip(to_spark_column_list([c for c, _ in order_by]), [m for _, m in order_by])

    w = Window.partitionBy(
        *partcols
    ).orderBy(
        *[c.desc() if mode.startswith('desc') else c.asc() for c, mode in ordercols]
    )

    return F.row_number().over(w).alias('rank')


def window_count(by, when=None):
    """
    Method to add a count column to each group over a window partitioned by 'by'
    You might want to count based on a condition within each group.
    By default it only counts the number of non null values.
    See example below

    >>> data = [('A', 100), ('B', 10), ('C', 120), ('A', 10), ('A', 200), ('B', 120), (None, 0)]
    >>> df = hive_context.createDataFrame(data, ['id', 'value'])
    +----+-----+
    |  id|value|
    +----+-----+
    |   A|  100|
    |   B|   10|
    |   C|  120|
    |   A|   10|
    |   A|  200|
    |   B|  120|
    |null|    0|
    +----+-----+
    >>> window_op = count(by='id')
    >>> df.withColumn('count', window_op)
    +----+-----+-----+
    |  id|value|count|
    +----+-----+-----+
    |   A|  100|    3|
    |   A|   10|    3|
    |   A|  200|    3|
    |   B|   10|    2|
    |   B|  120|    2|
    |   C|  120|    1|
    |null|    0|    1|
    +----+-----+-----+
    >>> window_op = count(by='id', when=(F.col('id').isin(['A', 'B'])))
    >>> df.withColumn('count', window_op)
    .+----+-----+-----+
    |  id|value|count|
    +----+-----+-----+
    |   A|  100|    3|
    |   A|   10|    3|
    |   A|  200|    3|
    |   B|   10|    2|
    |   B|  120|    2|
    |   C|  120|    0|
    |null|    0|    0|
    |null|   31|    0|
    +----+-----+-----+

    - :param by: The partition columns to count over.
    - :param when: Optional condition to apply.
    - :return: The count column object.
    """
    class_logger.info("Window count")
    partcols = to_spark_column_list(by)
    w = Window.partitionBy(*partcols)

    return F.count('*').over(w).alias('count') if when is None else F.count(F.when(when, True)).over(w).alias('count')


def create_empty_hive_table(hws, database, table, columns):
    """
      Create an empty Hive table
      :param hws : [HiveWarehouseSession]
      :param database: [String] Database to use
      :param table: [String] Name of the table to create
      :param columns: [List[(String,String)] Columns to create as (name, datatype) pairs
      :return
      """
    hws.setDatabase(database)
    new_table = hws.createTable(table).ifNotExists()
    for col in columns:
        new_table = new_table.column(*col)
    new_table.create()


def create_empty_hive_table_with_partition(hws, database, table, columns, partitions):
    """
      Create an empty Hive table with partitions
      :param hws : [HiveWarehouseSession]
      :param database: [String] Database to use
      :param table: [String] Name of the table to create
      :param columns: [List[(String,String)] Columns to create as (name, dataType) pairs
      :param partitions: [List[(String,String)]] Partitions to create as (name, dataType) pairs
      :return
    """
    hws.setDatabase(database)
    new_table = hws.createTable(table).ifNotExists()
    for col in columns:
        new_table = new_table.column(*col)
    for part in partitions:
        new_table = new_table.partition(*part)
    new_table.create()


def get_table_partitions(hive_warehouse_session, database, table):
    """
    Method to get table partitions using describe table functionality from Hive.

    - :param hive_context: The Spark Hive context.
    - :param database: The database to use.
    - :param table: The table to get the partitions from.
    - :return: The table partitions.
    """
    class_logger.debug("Getting table partitions for %s.%s" % (database, table))

    hive_warehouse_session.setDatabase(database)

    df_table_description = hive_warehouse_session.describeTable(table).collect()

    table_partitions = [r[0] for r in list(dropwhile(lambda x: x[0] != "# col_name", df_table_description))[1:]]

    class_logger.debug("Table partitions are %s" % table_partitions)

    return table_partitions


def drop_partitions(hive_warehouse_session, database, table, partition_list):
    """
    Method that generates and executes a drop partition SQL statement.

    - :param hive_context: The Spark Hive context.
    - :param database: The database to use.
    - :param table: The table to drop the partitions from.
    - :param partition_list: List of tuples with partition values and names.
    """
    class_logger.debug("Dropping partitions %s for %s.%s" % (partition_list, database, table))

    table_partitions = get_table_partitions(hive_warehouse_session=hive_warehouse_session,
                                            database=database,
                                            table=table)

    partitions = generate_partition_statements(partition_list=partition_list,
                                               table_partitions=table_partitions)

    class_logger.debug("Dropping partitions %s" % partitions)

    for p in partitions:
        cmd = "ALTER TABLE " + database + "." + table + " DROP IF EXISTS PARTITION(" + p + ") PURGE"
        class_logger.info(cmd)
        hive_warehouse_session.executeUpdate(cmd)


def analyze_table_statistics(hive_warehouse_session, database, table, partition_list=None):
    """
    Method that generates and executes a analyze statistics SQL statement

    - :param hive_warehouse_session: the current hive session
    - :param database: The database to use.
    - :param table: The table to analyze.
    - :param partition_list: List of tuples with partition values and names.
    """
    class_logger.info("Analyzing table statistics")

    def generate_analyze_partitions():
        table_partitions = get_table_partitions(hive_warehouse_session,
                                                database=database,
                                                table=table)

        xs = generate_partition_statements(partition_list=partition_list,
                                           table_partitions=table_partitions)

        xs = append_missing_partitions(partition_statements=xs,
                                       table_partitions=table_partitions)

        return [" PARTITION(" + x + ")" for x in xs]

    analyze_partition_list = generate_analyze_partitions() if partition_list else [""]

    for p in analyze_partition_list:
        cmd = "ANALYZE TABLE " + database + "." + table + p + " COMPUTE STATISTICS"

        class_logger.debug("Executing analyze command %s " % cmd)

        hive_warehouse_session.executeUpdate(cmd)


def count_partition_records(hive_warehouse_session, database, table, partition_list):
    """
    Method that counts the number of records on a table using Hive metastore queries

    - :param hive_warehouse_session: The Spark Hive context.
    - :param database: The database to use.
    - :param table: The table to count the partitions from.
    - :param partition_list: List of tuples with partition values and names.
    - :return:
    """
    class_logger.info("Counting partition records")

    def statement_has_all_partitions(statement, table_partitions):
        """
        Method that validates that the statement (s) has all the table partitions (t) in its statement

        - :param statement: The SQL statement.
        - :param table_partitions: The list of partitions.
        - :return: True if the statement has all the table partitions, False if not.
        """
        return reduce(lambda zs, z: zs & reduce(lambda ys, y: ys & (y in z), table_partitions, True), statement, True)

    def run_and_parse_query(p):
        """
        Method that executes a Hive metastore query and extracts the number of rows on a given partition

        - :param p: Partition name.
        """
        hive_warehouse_session.setDatabase(database)
        rows = hive_warehouse_session.execute("DESCRIBE FORMATTED " + table + " PARTITION (" + p + " )").collect()
        result = [int(r[2].strip()) for r in rows if "numRows" in (r[1] or u'')] if rows else []
        return result

    table_partitions = get_table_partitions(hive_warehouse_session,
                                            database=database,
                                            table=table)

    xs = generate_partition_statements(partition_list=partition_list,
                                       table_partitions=table_partitions)

    if not statement_has_all_partitions(statement=xs, table_partitions=table_partitions):
        xs = append_missing_partitions(partition_statements=xs,
                                       table_partitions=table_partitions)

    xs = show_table_partitions(hive_warehouse_session,
                               database=database,
                               table=table,
                               partition_list=xs)

    partition_records = sum(reduce(lambda acc, a: acc + a, [run_and_parse_query(p=x) for x in xs])) if xs else 0

    class_logger.debug("Partition records is %s" % partition_records)

    return partition_records


def show_table_partitions(hive_warehouse_session, database, table, partition_list):
    """
    Method that returns a complete partition list of a given table based on input partition_list filled values

    Input: Partition list is missing final level on partition
        partition_list = [
            "boe_report_date='2018-01-01', source_table_name",
            "boe_report_date='2018-01-02', source_table_name"
        ]

    Output: Adds to the partition list the values for the missing partition level
        expected = [
            "boe_report_date='2018-01-01',source_table_name='ti_ice_ot_raw_1'",
            "boe_report_date='2018-01-01',source_table_name='ti_ice_ot_raw_2'",
            "boe_report_date='2018-01-02',source_table_name='ti_ice_ot_raw_1'"
        ]

    - :param hive_context: The Spark Hive context.
    - :param database: The database to use.
    - :param table: The table to count the partitions from.
    - :param partition_list: List of tuples with partition values and names.
    - :return: The list of partitions of a table.
    """
    class_logger.debug("Getting list of partitions from %s.%s" % (database, table))

    def run_and_parse_query(p):
        """
        Executes a Hive metastore query and extract all partitions for a given partition (p) combo.

        - :param p: Partition name.
        """
        result = hive_warehouse_session.execute(
            "SHOW PARTITIONS " + database + "." + table + " PARTITION (" + p + " )").collect()
        return [re.sub(r"(=)|(/)", lambda x: {"=": "='", "/": "',"}[x.group(0)], r[0]) + "'" for r in result]

    table_partitions = sum([run_and_parse_query(p=partition) for partition in partition_list], [])

    class_logger.debug("Partitions are %s" % table_partitions)

    return table_partitions


def get_bloom_filter_columns(hive_warehouse_session, database, table):
    """
    Method to return list of bloom filter columns

    - :param hive_warehouse_session: The Spark Hive context.
    - :param database: The database to use.
    - :param table: The table to get bloom filters from.
    - :return: List of bloom filtered columns.
    """
    class_logger.info("Getting columns with bloom filters")

    df = hive_warehouse_session.execute("show create table " + database + "." + table)

    r = df.where("createtab_stmt LIKE '%orc.bloom.filter.columns%'").collect()

    bloom_filtered_columns = r[0][0].split("=")[1].split("'")[1].split(",") if r != [] else r

    class_logger.debug("Bloom filtered columns %s" % bloom_filtered_columns)

    return bloom_filtered_columns


def get_table_schema(hive_warehouse_session, database, table):
    """
    Method to retrieve pyspark.sql.schema from a table.

    - :param hive_warehouse_session: The Spark Hive context.
    - :param database: The database where the table belongs to.
    - :param table: The table to fetch the schema from.
    - :return: The schema if the table exists or None.
    """
    database_and_table = database + "." + table if database else table

    class_logger.debug("Getting table schema for %s" % database_and_table)

    if table_exists(hive_warehouse_session, database, table):
        return hive_warehouse_session.table(database_and_table).schema
    else:
        return None


def drop_hive_table(hive_warehouse_session, database, table):
    """
    Drop a table from Hive.

    - :param hive_warehouse_sessions : [HiveWarehouseSession]
    - :param database: [String] Database to use
    - :param table: [String] Name of the table to drop
    :return None if the table does not exist.
      """
    hive_warehouse_session.executeUpdate(
        "DROP TABLE IF EXISTS " + database + '.' + table) \
        if table_exists(hive_warehouse_session, database=database, table=table) \
        else None


def create_drop_partitions_cmd(database, table, partition_name, partition_value):
    """
    Method to create a alter table drop partitions HQL statement.
    ALTER TABLE DROP PARTITION to drop a partition for a table. This removes the data and metadata for this partition.
    The data is actually moved to the .Trash/Current directory if Trash is configured, unless PURGE is specified, but
    the metadata is completely lost. Specify purge here as for security reasons don't want to leave data in trash.

    - :param database: The Hive database to use.
    - :param table: The Hive table to use.
    - :param partition_name: The name of the partition to drop.
    - :param partition_value: The value of the partition to drop.
    - :return: The alter table drop partitions HQL statement.
    """
    class_logger.info("Creating drop partitions statement")
    properties = get_hive_properties()
    cmd = properties + [
        "ALTER TABLE %s.%s DROP PARTITION (%s='%s') PURGE;" % (database, table, partition_name, partition_value)]
    class_logger.debug("Drop partitions statement is %s" % cmd)
    return cmd


def analyze_table_statistics_cmd(database, table, table_partitions=None, partitions=None):
    """
    Method that generates and analyze statistics for a given 'database.table'.
    Optionally we can set 'partitions' in case we want to compute statistics for
    a subset of the table partitions.

    - :param database: The Hive database to use.
    - :param table: The Hive table to use.
    - :param table_partitions: Optional ordered list of partitions for the table.
    - :param partitions: A list of partition values and names.
    - :return: A list of the analyze statistics commands.
    """
    if not partitions:
        return ['ANALYZE TABLE %s.%s COMPUTE STATISTICS;' % (database, table)]

    parts = generate_partition_statements(partitions, table_partitions)
    parts = append_missing_partitions(parts, table_partitions)

    cmds = [
        'ANALYZE TABLE %s.%s PARTITION(%s) COMPUTE STATISTICS;' % (database, table, p)
        for p in parts
    ]

    return cmds


def get_hive_properties(default_hive_properties=None):
    """
    Method to get Hive properties in the correct format.
    Generic hive properties

    - :param default_hive_properties: An optional list of tuples with the hive properties.
    - :return: A list of strings that set hive properties like ["set hive.msck.path.validation=ignore"].
    """
    class_logger.info("Getting Hive properties")
    hive_properties = [("hive.msck.path.validation", "ignore")] if not bool(
        default_hive_properties) else default_hive_properties
    properties = ["set %s=%s;" % (prop, value) for prop, value in hive_properties]
    class_logger.debug("Hive properties are %s" % properties)
    return properties


# just delegate to the implementation from core_spark until we can clear this up!
# TODO: change references to this function to the one from core_spark
table_exists = is_table_exists


def table_has_partitions(hive_warehouse_session, database, table):
    """
    Validates if a table has partitions.

    - :param hc: HiveContext
    - :param database: Database
    - :param table: Table
    - :return: True if table has partitions, False if not
    """

    hive_warehouse_session.setDatabase(database)

    desc = hive_warehouse_session.describeTable(table)

    count = desc.filter(desc.col_name == '# col_name').count()

    return count == 1


def table_has_records(hive_warehouse_session, database, table, predicate=None):
    """
    Checks if a table has records for a given where condition

    - :param hc: HiveContext
    - :param database: Database
    - :param table: Table
    - :param predicate: Where condition to apply
    - :return: True if table has records, False if not
    """
    hive_warehouse_session.setDatabase(database)

    df = hive_warehouse_session.table(table)

    if predicate is not None:
        df = df.filter(predicate)

    return df.count() > 0


def generate_create_table_statement_by_dict(database, dict):
    """
    Generates a list of Hive 'CREATE TABLE' statements based on a dictionary where the keys correspond to the tables
    and the values correspond to the columns and each data type.

    Input:

    {"table_name": {"column1": "int", "column2": "string"},
    "table_name2": {"column1": "string", "column2": "string"}}

    Output:
    [CREATE TABLE IF NOT EXISTS database.table_name2 (column2 string, column1 string),
    CREATE TABLE IF NOT EXISTS database.table_name (column2 string, column1 int)]

    - :param database: Name of the Hive Database
    - :param dict: Dictionary with the corresponding table, columns and data types
    - :return: List with the statements
    """

    def get_columns(table_dict):
        columns_list_with_datatype = map(lambda column, data_type: column + ' ' + data_type, table_dict.keys(),
                                         table_dict.values())
        return reduce(lambda acc, x: acc + ', ' + x, columns_list_with_datatype)

    statement_list = []
    for table in dict.keys():
        statement_list.append(
            'CREATE TABLE IF NOT EXISTS ' + database + '.' + table + ' (' + get_columns(dict[table]) + ')')
    return statement_list
