import errno
import hashlib
import os
import subprocess
import tempfile
import time
import unittest

from unittest import TestCase
from decimal import Decimal
from itertools import izip

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import SparkSession
from pyspark_llap import HiveWarehouseSession

from etl_framework.common.constants.constants import CDP, HDP
from etl_framework.common.utils.util_functions import is_hdp_or_cdp

my_path = os.path.abspath(os.path.dirname(__file__))

_HDP_3_1_4_JARS = [
    "/usr/hdp/current/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.3.1.4.0-315.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-api-jdo-4.2.1.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-core-4.1.6.jar",
    "/usr/hdp/current/spark2-client/jars/datanucleus-rdbms-4.1.7.jar",
    "resources/spark-xml_2.10-0.4.1.jar"
]

# todo - these are jars available, assume move to later version of core
# /opt/cloudera/parcels/CDH/jars/datanucleus-api-jdo-4.2.4.jar
# /opt/cloudera/parcels/CDH/jars/datanucleus-core-4.1.17.jar
# /opt/cloudera/parcels/CDH/jars/datanucleus-core-4.1.6.jar
# /opt/cloudera/parcels/CDH/jars/datanucleus-rdbms-4.1.19.jar

_CDP_JARS = [
    '/opt/cloudera/parcels/CDH/lib/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.7.1.7.1000-141.jar',
    '/opt/cloudera/parcels/CDH/jars/datanucleus-api-jdo-4.2.4.jar',
    '/opt/cloudera/parcels/CDH/jars/datanucleus-core-4.1.17.jar',
    '/opt/cloudera/parcels/CDH/jars/datanucleus-rdbms-4.1.19.jar',
    'resources/spark-xml_2.10-0.4.1.jar'
]

from etl_framework.common.utils.app_logger import initialize_logging
class DummyLogArgs: pass
dummy_log_args = DummyLogArgs()
dummy_log_args.workflow_name = 'test_wf_name'
dummy_log_args.workflow_id = 'test_wf_id'
dummy_log_args.workflow_instance_id = 'test_wid'
dummy_log_args.local_log_path = os.path.join(tempfile.gettempdir(), os.getenv('USER'), 'boe_unittest_logs')


def define_extra_jars(platform_type, jars=None):
    """
    Determine jars needed for Spark job. This will depend on whether we are running on CDP or HDP machine. Adds the
    appropriate jars to the PYSPARK_SUBMIT_ARGS environment variable.
    """

    if jars is None:
        if platform_type == CDP:
            jars = _CDP_JARS
        elif platform_type == HDP:
            jars = _HDP_3_1_4_JARS
    else:
        if platform_type == CDP:
            jars = _CDP_JARS + list(set(jars) - set(_CDP_JARS))

        elif platform_type == HDP:
            jars = _HDP_3_1_4_JARS + list(set(jars) - set(_HDP_3_1_4_JARS))

    def resolve_relative_path_if_required(p):
        return p if p[0] == "/" else os.path.join(os.path.dirname(__file__), p)

    jars_paths = ",".join(resolve_relative_path_if_required(jar) for jar in jars)
    os.environ["PYSPARK_SUBMIT_ARGS"] = \
        "--jars '" + jars_paths + "' " + \
        "--conf 'spark.driver.extraJavaOptions=-Dderby.system.home=/home/" + os.getenv('USER') + \
        "' pyspark-shell"

    return jars


class EtlFrameworkSparkTestCase(TestCase):
    """
    Custom TestCase to add some BoE data specific boilerplate functionality
    """
    sparkSession = None
    sc = None
    hive_warehouse_session = None
    spark_config = None
    jars = None
    platform_type = None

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
    def initialize_spark_session(cls, config=()):
        cls.spark_config = config
        cls.platform_type = is_hdp_or_cdp()
        cls.jars = define_extra_jars(cls.platform_type, jars=None)

        if "TEST_JDBC_CONN" in os.environ:
            jdbc = os.environ["TEST_JDBC_CONN"]
        else:
            if "HOSTNAME" in os.environ:
                host = os.environ["HOSTNAME"]
            else:
                host = subprocess.check_output(['hostname'])
                host = host.rstrip('\n')
                host = host.rstrip(' ')

            if cls.platform_type == HDP:
                jdbc = "jdbc:hive2://" + host + \
                   ":2181/;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2-interactive"
            else:
                jdbc = "jdbc:hive2://" + host + \
                   ":2181/;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2"

        if cls.platform_type == HDP:
            session_builder = (
                SparkSession.builder
                    .appName("TestETLF_" + cls.__name__)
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
            )
        else:
            session_builder = (
                SparkSession.builder
                    .appName("TestETLF_" + cls.__name__)
                    .master("yarn")
                    .config("hive.exec.dynamic.partition", "true")
                    .config("hive.exec.dynamic.partition.mode", "nonstrict")
                    .config("spark.sql.orc.impl", "native")
                    .config("spark.sql.hive.convertMetastoreOrc", "true")
                    .config("spark.sql.crossJoin.enabled", "true")
                    .config("spark.sql.hive.llap", "false")
                    .config("spark.driver.memory", "2g")
                    .config("spark.executor.instances", "2")
                    .config("spark.sql.hive.hiveserver2.jdbc.url", jdbc)
                    .enableHiveSupport()
            )

        if config:
            for option in config:
                session_builder = session_builder.config(*option)

        cls.sparkSession = session_builder.getOrCreate()
        cls.sc = cls.sparkSession.sparkContext

        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")
        cls.hive_warehouse_session.executeUpdate("set hive.exec.dynamic.partition = true")
        cls.hive_warehouse_session.executeUpdate("set hive.exec.dynamic.partition.mode = nonstrict")
        cls.sparkSession.hws = cls.hive_warehouse_session
        cls.sc.setLogLevel("ERROR")

    @classmethod
    def setup_test_logger(cls):
        # create log folder if needed
        try:
            os.makedirs(dummy_log_args.local_log_path)
        except OSError as exc:
            if exc.errno == errno.EEXIST and os.path.isdir(dummy_log_args.local_log_path):
                pass
            else:
                raise

        # Delete old logs from more than 1 week ago
        now = time.time()

        for f in os.listdir(dummy_log_args.local_log_path):
            f = os.path.join(dummy_log_args.local_log_path, f)
            if os.stat(f).st_mtime < now - 7 * 86400:
                if os.path.isfile(f):
                    print('Do remove of old log file: %s' % f)
                    os.remove(f)

        # Start logging
        initialize_logging(spark_app_name='etl_framework_test_case',
                           local_log_path=dummy_log_args.local_log_path,
                           workflow_name=dummy_log_args.workflow_name,
                           workflow_id=dummy_log_args.workflow_id,
                           workflow_instance_id=dummy_log_args.workflow_instance_id)

    @classmethod
    def restart_spark_session(cls):
        cls.sc.stop()
        cls.initialize_spark_session(jars=cls.jars, config=cls.spark_config)

    def assertListEqual(self, list1, list2, msg=None, ignore_list_order=True):
        """
        How can an experienced engineer live without lists?
        """

        if len(list1) == len(list2):
            if ignore_list_order:
                list1.sort()
                list2.sort()

            if any(a != b for a, b in izip(list1, list2)):
                raise self.failureException(msg or 'Lists not equal %s: %s' % (list1, list2))
        else:
            raise self.failureException(msg or "list lengths differ: %d / %d" % (len(list1), len(list2)))

    def assertDataFrameEqual(self, df1, df2, verbose=True, msg=None, exclude_cols=None, cache=True):
        """
        Equality means both data (content) and metadata (column names, types, etc)
        """
        if cache:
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
            print("{df1}")
            df1.show(truncate=False)
            print("{df2}")
            df2.show(truncate=False)

            if verbose:
                print("'{df1} \ {df2}'")
                df1.subtract(df2).show(truncate=False)
                print("'{df2} \ {df1}'")
                df2.subtract(df1).show(truncate=False)

            raise self.failureException('DFs values are not equal %s : %s' % (df1.collect(), df2.collect()))

        if df1.count() != df2.count():
            raise self.failureException('DFs row counts are not equal')

        if cache:
            df1.unpersist()
            df2.unpersist()

    def assertDictAlmostEqual(self, d1, d2, places=7, preserve_value_list_order=True):
        """
        Asserts that two dictionaries have the same keys and values,
        with the values being compared up to specified precision.
        preserve_value_list_order can be used if the value item of the dictionary is a list and you want to compare
        the lists as they are or sort them first and then compare
        """
        self.assertListEqual(sorted(d1.keys()), sorted(d2.keys()))
        items = zip(sorted(d1.items()), sorted(d2.items()))

        for l in items:
            if not l:
                return None

            i, j = l
            key1, value1 = i
            key2, value2 = j

            if type(value1) != type(value2):
                raise self.failureException('Values are not equal %s : %s for key %s' % (value1, value2, key1))
            elif isinstance(value1, dict):
                self.assertDictAlmostEqual(value1, value2, places)
            elif isinstance(value1, Decimal):
                self.assertAlmostEqual(value1, value2, places)
            elif isinstance(value1, list):
                if preserve_value_list_order:
                    self.assertListEqual(value1, value2)
                else:
                    self.assertListEqual(sorted(value1), sorted(value2))
            else:
                self.assertEqual(value1, value2)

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

        df1.unpersist()
        df2.unpersist()

    def hash_dataframe(self, dataframe):
        df = reduce(lambda acc, x: acc.withColumn(x, F.col(x).cast(T.StringType())), dataframe.columns, dataframe)
        return hashlib.sha256((
                                      reduce(lambda acc, x: x.name + str(x.dataType) + acc, df.schema.fields, "") +
                                      reduce(lambda acc, x: acc + x.joined_values,
                                             df.withColumn("joined_values", F.concat_ws("_", *df.columns)).select(
                                                 "joined_values").collect(), "")).encode('utf-8')).hexdigest()

    # Set EtlFrameworkSparkTestCase.run_all() as an alias of unittest.main()
    run_all = unittest.main
