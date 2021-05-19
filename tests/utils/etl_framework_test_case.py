import hashlib
import os
import subprocess
import unittest
from itertools import izip
from decimal import Decimal

from pyspark.sql import functions as F, SparkSession
from pyspark.sql import types as T
from unittest import TestCase

from pyspark_llap import HiveWarehouseSession

_HDP_3_1_0_JARS = (
    "/usr/hdp/current/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.3.1.0.0-78.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-api-jdo-3.2.6.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-core-3.2.10.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-rdbms-3.2.9.jar",
    "resources/spark-xml_2.10-0.4.1.jar"
)

_HDP_3_1_4_JARS = (
    "/usr/hdp/current/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.3.1.4.0-315.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-api-jdo-4.2.1.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-core-4.1.6.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-rdbms-4.1.7.jar",
    "resources/spark-xml_2.10-0.4.1.jar"
)


def define_extra_jars(jars=_HDP_3_1_4_JARS):
    def resolve_relative_path_if_required(p):
        return p if p[0] == "/" else os.path.join(os.path.dirname(__file__), p)

    paths = ",".join(resolve_relative_path_if_required(jar) for jar in jars)
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--jars '" + paths + "' pyspark-shell"


class EtlFrameworkSparkTestCase(TestCase):
    def __init__(self, methodName=None):
        """
        The base 'TestCase' by default raises a ValueError if the instance does
        not have a method with the specified name 'methodName'.
        We need to stop the base constructor call to prevent this behaviour.

        Note: No longer an issue in Python3
        """
        if methodName:
            unittest.TestCase.__init__(self, methodName)

    @classmethod
    def initialize_spark_session(cls):
        define_extra_jars()

        if "TEST_JDBC_CONN" in os.environ:
            jdbc = os.environ["TEST_JDBC_CONN"]
        else:
            if "HOSTNAME" in os.environ:
                host = os.environ["HOSTNAME"]
            else:
                host = subprocess.check_output(['hostname'])
                host = host.rstrip('\n')
                host = host.rstrip(' ')

            jdbc = "jdbc:hive2://" + host + \
                   ":2181/;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2-interactive"

        sparkSession = (
            SparkSession.builder
                .appName("TestCCP_" + cls.__name__)
                .master("yarn")
                .config("hive.exec.dynamic.partition", "true")
                .config("hive.exec.dynamic.partition.mode", "nonstrict")
                .config("spark.sql.orc.impl", "native")
                .config("spark.sql.hive.convertMetastoreOrc", "true")
                .config("spark.sql.crossJoin.enabled", "true")
                .config("spark.sql.hive.llap", "true")
                .config("spark.driver.memory", "2g")
                .config("spark.sql.hive.hiveserver2.jdbc.url", jdbc)
                .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.session = sparkSession

        cls.sc = sparkSession.sparkContext

        cls.hws = HiveWarehouseSession.session(sparkSession).build()
        cls.hws.executeUpdate("set hive.tez.container.size = 1024")
        cls.hws.executeUpdate("set hive.exec.dynamic.partition = true")
        cls.hws.executeUpdate("set hive.exec.dynamic.partition.mode = nonstrict")

        cls.sc.setLogLevel("ERROR")

    def assertListEqual(self, list1, list2, msg=None):
        """
        How can an experienced engineer live without lists?
        """

        if len(list1) == len(list2):
            list1.sort()
            list2.sort()

            if any(a != b for a, b in izip(list1, list2)):
                raise self.failureException(msg or 'Lists not equal %s: %s' % (list1, list2))
        else:
            raise self.failureException(msg or "list lengths differ: %d / %d" % (len(list1), len(list2)))

    def assertDictAlmostEqual(self, d1, d2, places=7):
        """
        Asserts that two dictionaries have the same keys and values,
        with the values being compared up to specified precision
        """
        self.assertListEqual(sorted(d1.keys()), sorted(d2.keys()))

        def loop(l):
            if not l:
                return None

            i, j = l[0]
            key1, value1 = i
            key2, value2 = j

            if type(value1) != type(value2):
                raise self.failureException('Values are not equal %s : %s for key %s' % (value1, value2, key1))
            elif isinstance(value1, dict):
                self.assertDictAlmostEqual(value1, value2, places)
            elif isinstance(value1, Decimal):
                self.assertAlmostEqual(value1, value2, places)
            else:
                self.assertEqual(value1, value2)

            loop(l[1:])

        items = zip(sorted(d1.items()), sorted(d2.items()))
        loop(items)

    def assertDataFrameEqual(self, df1, df2, verbose=True, msg=None, exclude_cols=None):
        """
        Equality means both data (content) and metadata (column names, types, etc)
        """
        df1.cache()
        df2.cache()

        if df1.schema != df2.schema:
            raise self.failureException('DFs schemas are not equal %s : %s' % (df1.schema, df2.schema))

        if exclude_cols:
            keep_columns = filter(lambda col: col not in exclude_cols, df1.columns)
            df1 = df1.select(keep_columns)
            df2 = df2.select(keep_columns)

        if any([
            df1.subtract(df2).count() != 0,
            df2.subtract(df1).count() != 0,
        ]):
            df1.show(truncate=False)
            df2.show(truncate=False)

            if verbose:
                print("'{df1} \ {df2}'")
                df1.subtract(df2).show(truncate=False)
                print("'{df2} \ {df1}'")
                df2.subtract(df1).show(truncate=False)

            raise self.failureException('DFs values are not equal %s : %s' % (df1.collect(), df2.collect()))

    def assertDataFrameAlmostEqual(self, df1, df2, places=7):
        """
        Asserts the two dataframes are equal up to an acceptable precision
        Note: A dataframe is almost equal to another when their decimals differ up to a specified precision
        """

        df1.cache()
        df2.cache()

        if df1.schema != df2.schema:
            raise self.failureException('DFs schemas are not equal %s : %s' % (df1.schema, df2.schema))

        if any([
            df1.subtract(df2).count() != 0,
            df2.subtract(df1).count() != 0,
        ]):
            has_decimals = any([isinstance(f.dataType, T.DecimalType) for f in df1.schema.fields])
            if not has_decimals:
                df1.show()
                df2.show()
                raise self.failureException('DFs values are not equal %s : %s' % (df1.collect(), df2.collect()))

            for r1, r2 in zip(sorted(df1.collect()), sorted(df2.collect())):
                self.assertDictAlmostEqual(r1.asDict(), r2.asDict(), places)

    def hash_dataframe(self, dataframe):
        df = reduce(lambda acc, x: acc.withColumn(x, F.col(x).cast(T.StringType())), dataframe.columns, dataframe)
        return hashlib.sha256((
                                      reduce(lambda acc, x: x.name + str(x.dataType) + acc, df.schema.fields, "") +
                                      reduce(lambda acc, x: acc + x.joined_values,
                                             df.withColumn("joined_values", F.concat_ws("_", *df.columns)).select(
                                                 "joined_values").collect(), "")).encode('utf-8')).hexdigest()
