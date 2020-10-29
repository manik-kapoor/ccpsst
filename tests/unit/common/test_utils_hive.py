import datetime
import unittest
from pyspark.sql import types as T
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark_llap import HiveWarehouseSession, HIVE_WAREHOUSE_CONNECTOR

from cicd.utilities.hive import drop_database
from app.common.constants.constants import HIVE_APPEND
from app.common.data_access.utils_hive import to_spark_column_list, table_exists, table_has_partitions, \
    table_has_records, \
    get_table_partitions, drop_partitions, get_bloom_filter_columns, analyze_table_statistics, show_table_partitions, \
    count_partition_records, get_table_schema, drop_hive_table, \
    generate_partition_statements, append_missing_partitions, create_drop_partitions_cmd, analyze_table_statistics_cmd, \
    generate_create_table_statement_by_dict, write_dataframe_to_hive_table
from app.common.data_access.utils_hive import window_count
from app.common.data_access.utils_hive import window_precise_rank_by_partition
from app.common.data_access.utils_hive import window_rank_by_partition
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars

database = "test_db_test"


class TestUtilsHive(EtlFrameworkSparkTestCase):
    @classmethod
    def setUpClass(cls):
        define_extra_jars()

        sparkSession = (
            SparkSession.builder
                .appName("TestEtlFramework")
                .master("yarn")
                .config("hive.exec.dynamic.partition", "true")
                .config("hive.exec.dynamic.partition.mode", "nonstrict")
                .config("spark.sql.orc.impl", "native")
                .config("spark.sql.hive.convertMetastoreOrc", "true")
                .config("spark.sql.hive.llap", "true")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.sparkSession = sparkSession
        cls.sc = cls.sparkSession.sparkContext
        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")
        cls.sc.setLogLevel("INFO")
        cls.test_database_name = "testdb"

    @classmethod
    def tearDownClass(cls):
        drop_database(cls.hive_warehouse_session, database)
        cls.sc.stop()

    def test_to_spark_column_list(self):
        """
        Convert a [string] representing a column to a [pypsark.sql.Column]
        """
        self.assertEqual(len(to_spark_column_list('A')), 1)

        self.assertEqual(len(to_spark_column_list(['A', 'B'])), 2)

        self.assertEqual(to_spark_column_list('A')[0].__class__.__module__, 'pyspark.sql.column')

    def test_rank_ascending(self):
        """
        Rank lines within each group by ascendant order
        """
        data = [
            ('A', 100),
            ('B', 10),
            ('C', 120),
            ('A', 10),
            ('A', 200),
            ('B', 120),
            (None, 0)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'value'])
        res = df.withColumn('window_rank_by_partition',
                            window_rank_by_partition(partition_by='id', order_by='value', mode='ascending'))

        data = [
            ('A', 100, 2),
            ('B', 10, 1),
            ('C', 120, 1),
            ('A', 10, 1),
            ('A', 200, 3),
            ('B', 120, 2),
            (None, 0, 1)
        ]

        fields = [
            T.StructField('id', T.StringType()),
            T.StructField('value', T.LongType()),
            T.StructField('window_rank_by_partition', T.IntegerType())
        ]
        schema = T.StructType(fields)

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(res, expected)

    def test_rank_descending(self):
        """
        Rank lines within each group by descending order
        """
        data = [
            ('A', 100),
            ('B', 10),
            ('C', 120),
            ('A', 10),
            ('A', 200),
            ('B', 120),
            (None, 0)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'value'])
        res = df.withColumn('window_rank_by_partition',
                            window_rank_by_partition(partition_by='id', order_by='value', mode='descending'))

        data = [
            ('A', 100, 2),
            ('B', 10, 2),
            ('C', 120, 1),
            ('A', 10, 3),
            ('A', 200, 1),
            ('B', 120, 1),
            (None, 0, 1)
        ]

        fields = [
            T.StructField('id', T.StringType()),
            T.StructField('value', T.LongType()),
            T.StructField('window_rank_by_partition', T.IntegerType())
        ]
        schema = T.StructType(fields)

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(res, expected)

    def test_rank_op_compound_partition(self):
        """
        Rank lines within each compound group
        """
        data = [
            ('A', 'A', 10),
            ('A', 'B', 1),
            ('A', 'B', 10),
            ('A', 'A', 5),
            ('B', 'A', 10),
            ('B', 'A', 12),
            ('B', 'B', 10)
        ]

        df = self.sparkSession.createDataFrame(data, ['id1', 'id2', 'value'])
        res = df.withColumn('window_rank_by_partition',
                            window_rank_by_partition(partition_by=['id1', 'id2'], order_by='value', mode='descending'))

        data = [
            ('A', 'A', 10, 1),
            ('A', 'B', 1, 2),
            ('A', 'B', 10, 1),
            ('A', 'A', 5, 2),
            ('B', 'A', 10, 2),
            ('B', 'A', 12, 1),
            ('B', 'B', 10, 1)
        ]

        fields = [
            T.StructField('id1', T.StringType()),
            T.StructField('id2', T.StringType()),
            T.StructField('value', T.LongType()),
            T.StructField('window_rank_by_partition', T.IntegerType())
        ]
        schema = T.StructType(fields)

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(res, expected)

    def test_count(self):
        """
        Count the number of elements of each group
        """
        data = [
            ('A', 100),
            ('B', 10),
            ('C', 120),
            ('A', 10),
            ('A', 200),
            ('B', 120),
            (None, 0)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'value'])
        res = df.withColumn('count', window_count(by='id'))

        data = [
            ('A', 100, 3),
            ('B', 10, 2),
            ('C', 120, 1),
            ('A', 10, 3),
            ('A', 200, 3),
            ('B', 120, 2),
            (None, 0, 1)
        ]

        fields = [
            T.StructField('id', T.StringType()),
            T.StructField('value', T.LongType()),
            T.StructField('count', T.LongType(), False)
        ]
        schema = T.StructType(fields)

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(res, expected)

    def test_rank_precise(self):
        """
        Rank lines with fine grained control over the sorting order
        """
        data = [
            ('A', 20, 11, 100),
            ('A', 12, 10, 100),
            ('A', 12, 11, 100),
            ('B', 12, 11, 100),
            ('B', 12, 11, 110),
            ('C', 20, 11, 100),
            ('C', 20, 10, 100),
            ('C', 20, 11, 110),
            ('C', 22, 1, 1000),
            (None, 22, 1, 1000)
        ]

        df = self.sparkSession.createDataFrame(data, ['id1', 'val1', 'val2', 'val3'])
        res = df.withColumn('window_rank_by_partition', window_precise_rank_by_partition(partition_by=['id1'],
                                                                                         order_by=[('val1', 'asc'),
                                                                                                   ('val2', 'asc'),
                                                                                                   ('val3', 'desc')]))

        data = [
            ('A', 20, 11, 100, 3),
            ('A', 12, 10, 100, 1),
            ('A', 12, 11, 100, 2),
            ('B', 12, 11, 100, 2),
            ('B', 12, 11, 110, 1),
            ('C', 20, 11, 100, 3),
            ('C', 20, 10, 100, 1),
            ('C', 20, 11, 110, 2),
            ('C', 22, 1, 1000, 4),
            (None, 22, 1, 1000, 1),
        ]

        fields = [
            T.StructField('id1', T.StringType()),
            T.StructField('val1', T.LongType()),
            T.StructField('val2', T.LongType()),
            T.StructField('val3', T.LongType()),
            T.StructField('window_rank_by_partition', T.IntegerType())
        ]
        schema = T.StructType(fields)

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(res, expected)

    def test_count_when(self):
        """
        Count the number of times a condition is satisfied per group
        """
        data = [
            ('A', 100),
            ('B', 10),
            ('C', 120),
            ('A', 10),
            ('A', 200),
            ('B', 120),
            (None, 0),
            (None, 31)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'value'])

        fields = [
            T.StructField('id', T.StringType()),
            T.StructField('value', T.LongType()),
            T.StructField('count', T.LongType(), False)
        ]
        schema = T.StructType(fields)

        op = window_count(by='id', when=(F.col('value') > 30))
        res = df.withColumn('count', op)

        data = [
            ('A', 100, 2),
            ('B', 10, 1),
            ('C', 120, 1),
            ('A', 10, 2),
            ('A', 200, 2),
            ('B', 120, 1),
            (None, 0, 1),
            (None, 31, 1)
        ]

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(expected, res)

        op = window_count(by='id', when=(F.col('id').isin(['A'])))
        res = df.withColumn('count', op)

        data = [
            ('A', 100, 3),
            ('B', 10, 0),
            ('C', 120, 0),
            ('A', 10, 3),
            ('A', 200, 3),
            ('B', 120, 0),
            (None, 0, 0),
            (None, 31, 0)
        ]

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(expected, res)

        op = window_count(by='id', when=(F.col('id').isin(['A'])))
        res = df.withColumn('count', op)

        data = [
            ('A', 100, 3),
            ('B', 10, 0),
            ('C', 120, 0),
            ('A', 10, 3),
            ('A', 200, 3),
            ('B', 120, 0),
            (None, 0, 0),
            (None, 31, 0)
        ]

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(expected, res)

        op = window_count(by='id', when=(F.col('id').isin(['A', 'B'])))
        res = df.withColumn('count', op)

        data = [
            ('A', 100, 3),
            ('B', 10, 2),
            ('C', 120, 0),
            ('A', 10, 3),
            ('A', 200, 3),
            ('B', 120, 2),
            (None, 0, 0),
            (None, 31, 0)
        ]

        expected = self.sparkSession.createDataFrame(data, schema)
        self.assertDataFrameEqual(expected, res)

    def test_table_exists_valid(self):
        """
        Check that True is returned when validating if existing table exists in Hive
        """
        database = "testdb"

        table = "test_table_exists_valid"

        self.hive_warehouse_session.createDatabase(database, True)

        self.hive_warehouse_session.setDatabase(database)

        self.hive_warehouse_session.createTable(table).ifNotExists().column("key", "INT").column("value",
                                                                                                 "STRING").create()

        actual = table_exists(hive_warehouse_session=self.hive_warehouse_session, database=database, table=table)

        self.assertTrue(actual, "Expected valid table to exist")

    def test_table_exists_invalid(self):
        """
        Check that False is returned when validating if a non-existing table exists in Hive
        """
        database = "testdb"
        table = "invalid_table"

        self.hive_warehouse_session.createDatabase(database, True)

        self.hive_warehouse_session.setDatabase(database)

        actual = table_exists(hive_warehouse_session=self.hive_warehouse_session, database=database, table=table)

        self.assertFalse(actual, "Expected invalid table not to exist")

    def test_table_has_partitions_valid_with_data_single_partition(self):
        """
        Check that True is returned when validating if a table with a single partition has partitions
        """
        table = "test_table_has_partitions_valid_with_data_single_partition"

        self.hive_warehouse_session.createDatabase(database, True)

        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.dropTable(table, True, True)
        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "INT") \
            .column("value", "STRING") \
            .partition("dt", "STRING") \
            .create()

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType())
        ]
        schema = T.StructType(fields)

        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01'), (1, 'Sue', '2018-01-02')], schema)

        #df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode("append").option("partition", "dt").option("table", table).save()
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt')

        actual = table_has_partitions(hive_warehouse_session=self.hive_warehouse_session, database=database,
                                      table=table)

        self.assertTrue(actual, "Expected table with single partition to have partitions")

    def test_table_has_partitions_valid_with_data_multiple_partitions(self):
        """
        Check that True is returned when validating if a table with a multiple partitions has partitions
        """
        table = "test_table_has_partitions_valid_with_data_multiple_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.dropTable(table, True, True)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING) stored as orc')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-02', 'a1')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt,id')

        actual = table_has_partitions(self.hive_warehouse_session, database=database, table=table)

        self.assertTrue(actual, "Expected table with multiple partitions to have partitions")

    def test_table_has_partitions_valid_no_data(self):
        """
        Check that True is returned when validating if an empty table with partitions has partitions
        """
        table = "test_table_has_partitions_valid_no_data"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING)')

        actual = table_has_partitions(self.hive_warehouse_session, database=database, table=table)

        self.assertTrue(actual, "Expected table with single partition, but no data, to have partitions")

    def test_table_has_partitions_invalid_table_does_not_have_partitions(self):
        """
        Check that False is returned when validating if a table without partitions has partitions
        """
        table = "test_table_has_partitions_invalid_table_does_not_have_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, value STRING)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        actual = table_has_partitions(self.hive_warehouse_session, database=database, table=table)

        self.assertFalse(actual, "Expected table with no partitions to not have partitions")

    def test_table_has_records_valid_no_where(self):
        """
        Check that True is returned when validating without a where clause if a table has records
        """
        table = "test_table_has_records_valid_no_where"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, value STRING)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        actual = table_has_records(self.hive_warehouse_session, database=database, table=table)

        self.assertTrue(actual, "Expected table with records to have records without a where clause filter")

    def test_table_has_records_valid_where_predicate(self):
        """
        Check that True is returned when validating with a where clause if a table has records
        """
        table = "test_table_has_records_valid_where_predicate"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, name STRING, dt DATE)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('name', T.StringType()),
            T.StructField('dt', T.DateType())
        ]
        schema = T.StructType(fields)
        data = [
            (0, 'Bob', datetime.datetime(2018, 1, 1)),
            (0, 'Sue', datetime.datetime(2018, 2, 1)),
            (0, 'Tom', datetime.datetime(2018, 2, 5)),
            (0, 'Jon', None)
        ]
        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        predicate = F.col('dt') >= datetime.datetime(2018, 2, 1)
        actual = table_has_records(self.hive_warehouse_session, database=database, table=table, predicate=predicate)
        self.assertTrue(actual, "Expected table with records to have records with a where clause filter")

    def test_table_has_records_valid_where_predicate_empty(self):
        """
        Check that False is returned when validating with a where clause if a table has records
        """
        table = "test_table_has_records_valid_where_predicate_empty"
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, name STRING, dt DATE)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('name', T.StringType()),
            T.StructField('dt', T.DateType())
        ]
        schema = T.StructType(fields)
        data = [
            (0, 'Bob', datetime.datetime(2018, 1, 1)),
            (0, 'Sue', datetime.datetime(2018, 2, 1)),
            (0, 'Tom', datetime.datetime(2018, 2, 5)),
            (0, 'Jon', None)
        ]
        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        predicate = F.col('dt') >= datetime.datetime(2018, 3, 1)
        actual = table_has_records(self.hive_warehouse_session, database=database, table=table, predicate=predicate)
        self.assertFalse(actual, "Expected table with no records for the given predicate")

    def test_table_has_records_valid_none_predicate(self):
        """
        Check that True is returned when validating with a where clause if a table has records
        """
        table = "test_table_has_records_valid_none_predicate"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, name STRING, dt DATE)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('name', T.StringType()),
            T.StructField('dt', T.DateType())
        ]
        schema = T.StructType(fields)
        data = [
            (0, 'Bob', datetime.datetime(2018, 1, 1)),
            (0, 'Sue', datetime.datetime(2018, 2, 1)),
            (0, 'Tom', datetime.datetime(2018, 2, 5)),
            (0, 'Jon', None)
        ]
        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        actual = table_has_records(self.hive_warehouse_session, database=database, table=table)
        self.assertTrue(actual, "Expected table with records to have records with a where clause filter")

    def test_table_has_records_valid_compound_predicate(self):
        """
        Check that True is returned when validating with a where clause if a table has records
        """
        table = "test_table_has_records_valid_compound_predicate"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, name STRING, dt DATE)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('name', T.StringType()),
            T.StructField('dt', T.DateType())
        ]
        schema = T.StructType(fields)
        data = [
            (0, 'Bob', datetime.datetime(2018, 1, 1)),
            (0, 'Sue', datetime.datetime(2018, 2, 1)),
            (0, 'Sue', datetime.datetime(2018, 3, 1)),
            (0, 'Tom', datetime.datetime(2018, 2, 5)),
            (0, 'Jon', None)
        ]
        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        predicate = (F.col('name') == 'Sue') & ((F.col('key') != 1) | (F.col('dt') >= datetime.datetime(2018, 3, 1)))
        actual = table_has_records(self.hive_warehouse_session, database=database, table=table, predicate=predicate)
        self.assertTrue(actual)

        predicate = (F.col('name') == 'Zed') & ((F.col('key') != 1) | (F.col('dt') >= datetime.datetime(2018, 3, 1)))
        actual = table_has_records(self.hive_warehouse_session, database=database, table=table,
                                   predicate=predicate)
        self.assertFalse(actual)

    def test_table_has_records_invalid_empty_table(self):
        """
        Check that False is returned when validating on an empty table
        """
        table = "test_table_has_records_invalid_empty_table"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, name STRING, dt DATE)')

        actual = table_has_records(self.hive_warehouse_session, database=database, table=table)

        self.assertFalse(actual, "Expected empty table to not have records")

    def test_generate_table_statements_single(self):
        """
        Validate that a single partition statement is generated
        """
        partition_list = {'2018-10-10': 'date', 'cme': 'file_type'}
        table_partitions = ['file_type', 'date']

        actual = generate_partition_statements(partition_list, table_partitions)
        expected = ["file_type='cme', date='2018-10-10'"]

        self.assertEqual(actual, expected)

    def test_generate_table_statements_multiple(self):
        """
        Validate that two partition statements are generated
        """
        partition_list = {'2018-10-10': 'date', 'cme': 'file_type', '2018-10-11': 'date'}
        table_partitions = ['file_type', 'date']

        actual = generate_partition_statements(partition_list, table_partitions)
        expected = ["file_type='cme', date='2018-10-10'", "file_type='cme', date='2018-10-11'"]

        self.assertEqual(actual, expected)

    def test_generate_table_statements_missing(self):
        """
        Validate that partition statements is generated only for the partition given
        """
        partition_list = {'2018-10-10': 'date', 'cme': 'file_type', '2018-10-11': 'date'}
        table_partitions = ['date']

        actual = generate_partition_statements(partition_list, table_partitions)
        expected = ["date='2018-10-10'", "date='2018-10-11'"]

        self.assertEqual(actual, expected)

    def test_append_missing_partitions_single(self):
        """
        Validate that partition statements is generated only for the partition given
        """
        partition_statements = ["date='2018-10-10'"]
        table_partitions = ['date', 'file']

        actual = append_missing_partitions(partition_statements, table_partitions)
        expected = ["date='2018-10-10', file"]

        self.assertEqual(actual, expected)

    def test_append_missing_partitions_multiple_statements(self):
        partition_statements = ["date='2018-10-10'", "date='2018-10-11'"]
        table_partitions = ['date', 'file']

        actual = append_missing_partitions(partition_statements, table_partitions)
        expected = ["date='2018-10-10', file", "date='2018-10-11', file"]

        self.assertEqual(actual, expected)

    def test_append_missing_partitions_multiple_partitions(self):
        partition_statements = ["date='2018-10-10'", "date='2018-10-11'"]
        table_partitions = ['date', 'file', 'other']

        actual = append_missing_partitions(partition_statements, table_partitions)
        expected = ["date='2018-10-10', file, other", "date='2018-10-11', file, other"]

        self.assertEqual(actual, expected)

    def test_append_missing_partitions_complete(self):
        partition_statements = ["date='2018-10-10', file='a'", "date='2018-10-11', file='a'"]
        table_partitions = ['date', 'file']

        actual = append_missing_partitions(partition_statements, table_partitions)
        expected = ["date='2018-10-10', file='a'", "date='2018-10-11', file='a'"]

        self.assertEqual(actual, expected)

    def test_get_table_partitions_valid_with_data_single(self):
        """
        Check that True is returned when validating if a table with a single partition has partitions
        """
        table = "test_private_get_table_partitions_valid_with_data_single"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING) stored as orc')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01'), (1, 'Sue', '2018-01-02')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt')

        actual = get_table_partitions(self.hive_warehouse_session, database=database, table=table)
        expected = ['dt']

        self.assertEquals(actual, expected, "Expected table with single partition to have partitions")

    def test_get_table_partitions_valid_with_data_multiple(self):
        """
        Check that True is returned when validating if a table with a single partition has partitions
        """
        table = "test_private_get_table_partitions_valid_with_data_multiple"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING) stored as orc')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-02', 'a1')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt,id')

        actual = get_table_partitions(self.hive_warehouse_session, database=database, table=table)
        expected = ['dt', 'id']

        self.assertEquals(actual, expected, "Expected table with multiple partitions to have partitions")

    def test_get_table_partitions_valid_no_data(self):
        """
        Check that True is returned when validating if a table with a single partition has partitions
        """

        table = "test_private_get_table_partitions_valid_no_data"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING)')

        actual = get_table_partitions(self.hive_warehouse_session, database=database, table=table)
        expected = ['dt', 'id']

        self.assertEquals(actual, expected, "Expected table with multiple partitions and no data to have partitions")

    def test_get_table_partitions_invalid_no_partitions(self):
        """
        Check that an empty list is returned for a table with no partitions
        """

        table = "test_private_get_table_partitions_invalid_no_partitions"

        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, value STRING)')

        actual = get_table_partitions(self.hive_warehouse_session, database=database, table=table)
        expected = []

        self.assertEquals(actual, expected, "Expected table with no partitions to not have partitions")

    def test_drop_partitions_single_partition(self):
        """
        Table with partitions has partition deleted for a valid single partition input
        """

        table = "test_private_drop_partitions_valid_single_partition"
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING) stored as orc')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01'), (1, 'Sue', '2018-01-02')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt')

        partition_list = {'2018-01-01': 'dt'}

        drop_partitions(self.hive_warehouse_session, database=database, table=table,
                        partition_list=partition_list)

        df = self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table)
        actual = set(df.collect())

        expected = set(self.sparkSession.createDataFrame([(1, 'Sue', '2018-01-02')], schema).collect())

        self.assertEqual(actual, expected)

    def test_drop_partitions_multiple_partitions(self):
        """
        Table with partitions has partitions deleted for a valid partitions input
        """

        table = "test_private_drop_partitions_valid_multiple_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-02', 'a1')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition", 'dt,id').option("table",
                                                                                                     table).save()

        partition_list = {'2018-01-01': 'dt', 'a1': 'id'}

        drop_partitions(self.hive_warehouse_session, database=database, table=table,
                        partition_list=partition_list)

        actual = set(self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table).collect())
        expected = set(self.sparkSession.createDataFrame([(1, 'Sue', '2018-01-02', 'a1')], schema).collect())

        self.assertEqual(actual, expected, "Expected nested partition to be deleted")

    def test_drop_partitions_multiple_partitions_with_multiple_entries(self):
        """
        Table with partitions has partitions deleted for a multiple valid partitions input
        """
        table = "test_private_drop_partitions_valid_multiple_partitions_with_multiple_entries"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame(
            [
                (0, 'Bob', '2018-01-01', 'a1'),
                (1, 'Sue', '2018-01-02', 'a1'),
                (2, 'Steve', '2018-01-01', 'a2')
            ], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition", 'dt,id').option("table",
                                                                                                     table).save()

        partition_list = {'a2': 'id', '2018-01-01': 'dt', 'a1': 'id'}

        drop_partitions(self.hive_warehouse_session, database=database, table=table,
                        partition_list=partition_list)

        actual = set(self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table).collect())
        expected = set(self.sparkSession.createDataFrame([(1, 'Sue', '2018-01-02', 'a1')], schema).collect())

        self.assertEqual(actual, expected)

    def test_drop_partitions_partition_does_not_exist(self):
        """
        Table with partitions does not have partitions deleted for a non existing partitions input
        """

        table = "test_private_drop_partitions_valid_partition_does_not_exist"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING) stored as orc')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt,id')

        partition_list = {'a5': 'id', '2018-01-13': 'dt', 'a1': 'id'}

        drop_partitions(self.hive_warehouse_session, database=database, table=table,
                        partition_list=partition_list)

        actual = set(self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table).collect())
        expected = set(self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1')], schema).collect())

        self.assertEqual(actual, expected)

    def test_drop_partitions_multiple_partitions_single_entry(self):
        """
        Table with partitions has partitions deleted for a multiple valid partitions input
        """

        table = "test_drop_partitions_valid_multiple_partitions_single_entry"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING)')

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)
        df = self.sparkSession.createDataFrame(
            [
                (0, 'Bob', '2018-01-01', 'a1'),
                (1, 'Steve', '2018-01-01', 'a2'),
                (2, 'Sue', '2018-01-02', 'a1')
            ], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition", 'dt,id').option("table",
                                                                                                     table).save()

        partition_list = {'2018-01-01': 'dt'}

        drop_partitions(self.hive_warehouse_session, database=database, table=table,
                        partition_list=partition_list)

        actual = set(self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table).collect())
        expected = set(self.sparkSession.createDataFrame([(2, 'Sue', '2018-01-02', 'a1')], schema).collect())

        self.assertEqual(actual, expected)

    def test_get_bloom_filter_columns_valid(self):
        """
        Expect a list of column when calling method on a table with bloom filters
        """

        table = "test_get_bloom_filter_columns_valid"
        bloom_columns = ['counterparty_id', 'id_of_the_other_counterparty']

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
           CREATE TABLE IF NOT EXISTS %s.%s
           (
               counterparty_id STRING,
               id_of_the_other_counterparty STRING,
               other_column DATE
           )
           PARTITIONED BY (boe_report_date STRING)
           STORED AS ORC
           TBLPROPERTIES
           (
               "orc.bloom.filter.columns"="%s"
           )
           """ % (
            database,
            table,
            ",".join(bloom_columns)
        )

        self.hive_warehouse_session.executeUpdate(sql)

        actual = get_bloom_filter_columns(self.hive_warehouse_session, database, table)
        expected = bloom_columns

        self.assertEqual(actual, expected)

    def test_get_bloom_filter_columns_empty_list(self):
        """
        Expect an empty list when calling method on a table with no bloom filters
        """

        table = "test_get_bloom_filter_columns_empty_list"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
           CREATE TABLE IF NOT EXISTS %s.%s
           (
               counterparty_id STRING,
               id_of_the_other_counterparty STRING,
               other_column DATE
           )
           PARTITIONED BY (boe_report_date STRING)
           """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        actual = get_bloom_filter_columns(self.hive_warehouse_session, database, table)
        expected = []

        self.assertEqual(actual, expected)

    def test_analyze_table_statistics_single_partition(self):
        """
        Run analyze statistics for a table with a single partition
        """

        table = "test_analise_table_statistics_single_partition"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
           CREATE TABLE IF NOT EXISTS %s.%s
           (
               key STRING,
               value STRING
           )
           PARTITIONED BY (boe_report_date STRING)
           """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01'),
            ('1', 'Steve', '2018-01-01'),
            ('2', 'Sue', '2018-01-02')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition", 'boe_report_date').option("table",
                                                                                                               table).save()

        partition_list = {'2018-01-01': 'boe_report_date'}

        analyze_table_statistics(self.hive_warehouse_session, database, table, partition_list)

        result = self.hive_warehouse_session.execute(
            "DESCRIBE FORMATTED "
            + table
            + " PARTITION(boe_report_date='2018-01-01')"
        ).collect()

        for idx, r in enumerate(result): print "%d, %s" % (idx, r)
        actual = [r[2].strip() for r in result if r[1] and r[1].startswith(u"numRows ")]
        expected = ["2"]

        self.assertEqual(actual, expected)

    def test_analyze_table_statistics_multiple_partitions(self):
        """
        Run analyze statistics for a table with a multiple partitions
        """
        table = "test_analise_table_statistics_multiple_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
           CREATE TABLE IF NOT EXISTS %s.%s
           (
               key STRING,
               value STRING
           )
           PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
           """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {'ti_ice_ot_raw_1': 'source_table_name', '2018-01-01': 'boe_report_date'}

        analyze_table_statistics(self.hive_warehouse_session, database, table, partition_list)

        result = self.hive_warehouse_session.execute(
            "DESCRIBE FORMATTED "
            + table
            + " PARTITION(boe_report_date='2018-01-01', source_table_name='ti_ice_ot_raw_1')"
        ).collect()

        for idx, r in enumerate(result): print "%d, %s" % (idx, r)
        actual = [r[2].strip() for r in result if r[1] and r[1].startswith(u"numRows ")]
        expected = ["2"]

        self.assertEqual(actual, expected)

    def test_analyze_table_statistics_no_partitions(self):
        """
        Run analyze statistics for a table with no partition
        """
        table = "test_analise_table_statistics_no_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
              CREATE TABLE IF NOT EXISTS %s.%s
              (
                  key STRING,
                  value STRING,
                  boe_report_date STRING
              ) stored as orc
              """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01'),
            ('1', 'Steve', '2018-01-01'),
            ('2', 'Sue', '2018-01-02')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", table).save()

        analyze_table_statistics(self.hive_warehouse_session, database, table)

        result = self.hive_warehouse_session.execute(
            "DESCRIBE FORMATTED "
            + table
        ).collect()

        for idx, r in enumerate(result): print "%d, %s" % (idx, r)
        actual = [r[2].strip() for r in result if r[1] and r[1].startswith(u"numRows ")]
        expected = ["3"]

        self.assertEqual(actual, expected)

    def test_analyze_table_statistics_multiple_partition_by(self):
        """
        Run analyze statistics for a table with a multiple partitions
        """

        table = "test_analyze_table_statistics_multiple_partition_by"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
           CREATE TABLE IF NOT EXISTS %s.%s
           (
               key STRING,
               value STRING
           )
           PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
           """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            'ti_ice_ot_raw_1': 'source_table_name', '2018-01-01': 'boe_report_date', '2018-01-02': 'boe_report_date'
        }

        analyze_table_statistics(self.hive_warehouse_session, database, table, partition_list)

        result = self.hive_warehouse_session.execute(
            "DESCRIBE FORMATTED "
            + table
            + " PARTITION(boe_report_date='2018-01-01', source_table_name='ti_ice_ot_raw_1')"
        ).collect()

        for idx, r in enumerate(result): print "%d, %s" % (idx, r)
        actual = [r[2].strip() for r in result if r[1] and r[1].startswith(u"numRows ")]
        expected = ["2"]

        self.assertEqual(actual, expected)

    def test_analyze_table_statistics_missing_partitions(self):
        """
        Run analyze statistics for a table with a multiple partitions
        """

        table = "test_analyze_table_statistics_missing_partitions1"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)

        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
            stored as orc
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        # df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
        #                                                               'boe_report_date,source_table_name').option(
        #  "table", table).save()

        partitions = []
        partitions.append('boe_report_date')
        partitions.append('source_table_name')
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions=partitions)

        partition_list = {
            '2018-01-01': 'boe_report_date', '2018-01-02': 'boe_report_date'
        }

        analyze_table_statistics(self.hive_warehouse_session, database, table, partition_list)

        result = self.hive_warehouse_session.execute(
            "DESCRIBE FORMATTED "
            + table
            + " PARTITION(boe_report_date='2018-01-01', source_table_name='ti_ice_ot_raw_1')"
        ).collect()

        for idx, r in enumerate(result): print "%d, %s" % (idx, r)
        actual = [r[2].strip() for r in result if r[1] and r[1].startswith(u"numRows ")]
        expected = ["2"]

        self.assertEqual(actual, expected)

    def test_show_table_partitions(self):
        """
        Run show partitions for a table with a multiple partitions
        """
        table = "test_show_table_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.dropTable(table, True, True)
        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING) stored as orc
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='boe_report_date,source_table_name')

        partition_list = [
            "boe_report_date='2018-01-01', source_table_name",
            "boe_report_date='2018-01-02', source_table_name"
        ]

        # Sorted added to when comparing to expected, given that extractions from self.sparkSession do not guarantee order
        actual = sorted(show_table_partitions(self.hive_warehouse_session, database, table, partition_list))
        expected = [
            "boe_report_date='2018-01-01',source_table_name='ti_ice_ot_raw_1'",
            "boe_report_date='2018-01-01',source_table_name='ti_ice_ot_raw_2'",
            "boe_report_date='2018-01-02',source_table_name='ti_ice_ot_raw_1'"
        ]

        self.assertEqual(actual, expected)

    def test_count_partition_records_multiple_list(self):
        """
        Count number of records for multiple partitions with an incomplete list
        """

        table = "test_count_partition_records_multiple_list"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            '2018-01-01': 'boe_report_date',
            '2018-01-02': 'boe_report_date'
        }

        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-01', source_table_name) COMPUTE STATISTICS")
        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-02', source_table_name) COMPUTE STATISTICS")

        actual = count_partition_records(self.hive_warehouse_session, database, table, partition_list)
        expected = 4

        self.assertEqual(actual, expected)

    def test_count_partition_records_single_list(self):
        """
        Count number of records for one partition with an incomplete list
        """

        table = "test_count_partition_records_single_list"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            '2018-01-01': 'boe_report_date'
        }

        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-01', source_table_name) COMPUTE STATISTICS")
        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-02', source_table_name) COMPUTE STATISTICS")

        actual = count_partition_records(self.hive_warehouse_session, database, table, partition_list)
        expected = 3

        self.assertEqual(actual, expected)

    def test_count_partition_records_single_direct(self):
        """
        Count number of records for a single partitions with a complete list
        """

        table = "test_count_partition_records_single_direct"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
             CREATE TABLE IF NOT EXISTS %s.%s
             (
                 key STRING,
                 value STRING
             )
             PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
             """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            '2018-01-01': 'boe_report_date', 'ti_ice_ot_raw_1': 'source_table_name'
        }

        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-01', source_table_name) COMPUTE STATISTICS")
        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-02', source_table_name) COMPUTE STATISTICS")

        actual = count_partition_records(self.hive_warehouse_session, database, table, partition_list)
        expected = 2

        self.assertEqual(actual, expected)

    def test_count_partition_records_multiple_direct(self):
        """
        Count number of records for multiple partitions with a complete list
        """

        table = "test_count_partition_records_multiple_direct"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            '2018-01-01': 'boe_report_date',
            '2018-01-02': 'boe_report_date',
            'ti_ice_ot_raw_1': 'source_table_name'
        }

        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-01', source_table_name) COMPUTE STATISTICS")
        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-02', source_table_name) COMPUTE STATISTICS")

        actual = count_partition_records(self.hive_warehouse_session, database, table, partition_list)
        expected = 3

        self.assertEqual(actual, expected)

    def test_count_partition_records_does_not_exist(self):
        """
        Count number of records for multiple partitions with a complete list
        """

        table = "test_count_partition_records_does_not_exist"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        sql = """
            CREATE TABLE IF NOT EXISTS %s.%s
            (
                key STRING,
                value STRING
            )
            PARTITIONED BY (boe_report_date STRING, source_table_name STRING)
            """ % (
            database,
            table
        )

        self.hive_warehouse_session.executeUpdate(sql)

        fields = [
            T.StructField('key', T.StringType()),
            T.StructField('value', T.StringType()),
            T.StructField('boe_report_date', T.StringType()),
            T.StructField('source_table_name', T.StringType())
        ]
        schema = T.StructType(fields)

        data = [
            ('0', 'Bob', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('1', 'Steve', '2018-01-01', 'ti_ice_ot_raw_1'),
            ('2', 'James', '2018-01-01', 'ti_ice_ot_raw_2'),
            ('3', 'Sue', '2018-01-02', 'ti_ice_ot_raw_1')
        ]

        df = self.sparkSession.createDataFrame(data, schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition",
                                                                        'boe_report_date,source_table_name').option(
            "table", table).save()

        partition_list = {
            '2017-01-01': 'boe_report_date'
        }

        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-01', source_table_name) COMPUTE STATISTICS")
        self.hive_warehouse_session.executeUpdate("ANALYZE TABLE " + table
                                                  + " PARTITION(boe_report_date='2018-01-02', source_table_name) COMPUTE STATISTICS")

        actual = count_partition_records(self.hive_warehouse_session, database, table, partition_list)
        expected = 0

        self.assertEqual(actual, expected)

    def test_get_table_schema_valid(self):
        table = "test_get_table_schema_valid"

        fields = [
            T.StructField('key', T.IntegerType()),
            T.StructField('value', T.StringType()),
            T.StructField('dt', T.StringType()),
            T.StructField('id', T.StringType())
        ]
        schema = T.StructType(fields)

        self.hive_warehouse_session.setDatabase(database)

        (self.sparkSession.createDataFrame([(1, "test", "test_dt", "test_id")], schema)
         .write
         .format(HIVE_WAREHOUSE_CONNECTOR)
         .mode("overwrite")
         .option("table", table)
         .save())

        actual = get_table_schema(self.hive_warehouse_session,
                                  database=database,
                                  table=table)
        expected = schema

        self.assertEquals(actual, expected)

    def test_get_table_schema_invalid(self):
        database = ""
        table = "error"

        actual = get_table_schema(self.hive_warehouse_session,
                                  database=database,
                                  table=table)
        expected = None
        self.assertEquals(expected, actual)

    def test_drop_hive_table_given_non_existing_table_should_return_none(self):
        actual = drop_hive_table(self.hive_warehouse_session,
                                 database="default",
                                 table="non_existing_table")
        expected = None
        self.assertEquals(expected, actual)

    def test_drop_hive_table_given_existing_table_should_drop_table(self):

        table = "test_table_exists_valid"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS ' + table)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, value STRING)')

        drop_hive_table(self.hive_warehouse_session, database=database, table=table)
        actual = table_exists(self.hive_warehouse_session, database=database, table=table)
        self.assertFalse(actual)

    def test_drop_partitions_cmd(self):
        database = 'database'
        table = 'table'
        date = '1990-11-19'
        partition_name = "boe_report_date"

        properties = [
            'set hive.msck.path.validation=ignore;'
        ]
        expected = properties + [
            "ALTER TABLE %s.%s DROP PARTITION (%s='%s') PURGE;" % (database, table, partition_name, date)]

        actual = create_drop_partitions_cmd(database=database,
                                            table=table,
                                            partition_name=partition_name,
                                            partition_value=date)
        self.assertEqual(expected, actual)

    def test_analyze_table_statistics_cmd_no_partitions(self):
        database = 'database'
        table = 'table'
        expected = ["ANALYZE TABLE database.table COMPUTE STATISTICS;"]
        actual = analyze_table_statistics_cmd(database, table)
        self.assertListEqual(actual, expected)

    def test_analyze_table_statistics_cmd_single_simple_partition(self):
        database = 'database'
        table = 'table'
        table_partitions = ['boe_report_date']
        partitions = {
            '2018-01-01': 'boe_report_date'
        }
        expected = [
            "ANALYZE TABLE database.table PARTITION(boe_report_date='2018-01-01') COMPUTE STATISTICS;"
        ]
        actual = analyze_table_statistics_cmd(database, table, table_partitions, partitions)
        self.assertListEqual(actual, expected)

    def test_analyze_table_statistics_cmd_single_nested_partition(self):
        database = 'database'
        table = 'table'
        table_partitions = ['source_table_name', 'boe_report_date']
        partitions = {
            'ti_ice_ot_raw_1': 'source_table_name',
            '2018-01-01': 'boe_report_date'
        }
        expected = [
            "ANALYZE TABLE database.table PARTITION(source_table_name='ti_ice_ot_raw_1', boe_report_date='2018-01-01') COMPUTE STATISTICS;"
        ]
        actual = analyze_table_statistics_cmd(database, table, table_partitions, partitions)
        self.assertListEqual(actual, expected)

    def test_analyze_table_statistics_cmd_multiple_nested_partition(self):
        database = 'database'
        table = 'table'
        table_partitions = ['source_table_name', 'boe_report_date']
        partitions = {
            'ti_ice_ot_raw_1': 'source_table_name', '2018-01-01': 'boe_report_date', '2018-01-02': 'boe_report_date'
        }
        expected = [
            "ANALYZE TABLE database.table PARTITION(source_table_name='ti_ice_ot_raw_1', boe_report_date='2018-01-01') COMPUTE STATISTICS;",
            "ANALYZE TABLE database.table PARTITION(source_table_name='ti_ice_ot_raw_1', boe_report_date='2018-01-02') COMPUTE STATISTICS;",
        ]
        actual = analyze_table_statistics_cmd(database, table, table_partitions, partitions)
        self.assertListEqual(actual, expected)

    def test_analyze_table_statistics_cmd_missing_partition_value(self):
        database = 'database'
        table = 'table'
        table_partitions = ['report_date', 'filename']
        partitions = {
            '2018-01-01': 'report_date', '2018-01-02': 'report_date'
        }

        expected = [
            "ANALYZE TABLE database.table PARTITION(report_date='2018-01-01', filename) COMPUTE STATISTICS;",
            "ANALYZE TABLE database.table PARTITION(report_date='2018-01-02', filename) COMPUTE STATISTICS;",
        ]
        actual = analyze_table_statistics_cmd(database, table, table_partitions, partitions)
        self.assertListEqual(actual, expected)

    def test_generate_create_table_statement_by_dict_with_one_key(self):
        dict = {"my_table": {"column_a": "string", "column_b": "int"}}
        expected = ["CREATE TABLE IF NOT EXISTS dev.my_table (column_b int, column_a string)"]
        actual = generate_create_table_statement_by_dict("dev", dict)
        self.assertEquals(expected, actual)

    def test_generate_create_table_statement_by_dict_more_than_one_key(self):
        dict = {"my_table": {"column_a": "int", "column_b": "string"},
                "my_table2": {"column_a": "string", "column_b": "string"}}
        expected = ["CREATE TABLE IF NOT EXISTS dev.my_table2 (column_b string, column_a string)",
                    "CREATE TABLE IF NOT EXISTS dev.my_table (column_b string, column_a int)"]

        actual = generate_create_table_statement_by_dict("dev", dict)
        self.assertEquals(expected, actual)

    def test_generate_create_table_statement_by_dict_more_than_one_key_and_different_number_of_columns(self):
        dict = {"my_table": {"column_a": "int", "column_b": "string"},
                "my_table2": {"column_a": "string", "column_b": "string"},
                "my_table3": {"column_a": "string", "column_b": "string", "column_c": "int", "column_d": "string"}}
        expected = [
            "CREATE TABLE IF NOT EXISTS dev.my_table3 (column_d string, column_c int, column_b string, column_a string)",
            "CREATE TABLE IF NOT EXISTS dev.my_table2 (column_b string, column_a string)",
            "CREATE TABLE IF NOT EXISTS dev.my_table (column_b string, column_a int)"]

        actual = generate_create_table_statement_by_dict("dev", dict)
        self.assertEquals(expected, actual)


if __name__ == '__main__':
    unittest.main()
