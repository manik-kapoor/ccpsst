import glob
import logging
import os

from pyspark import SparkConf
from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql import SQLContext
from pyspark_llap import HiveWarehouseSession

logger = logging.getLogger(__name__)


def quiet_py4j(sc, level=logging.WARN):
    """
    Reduce the amount of trace info produced by Spark's runtime
    In Spark 2.x we can configure it dynamically:
    `spark.sparkContext.setLogLevel('WARN')`
    """
    logging.getLogger('py4j').setLevel(level)

    logger = sc._jvm.org.apache.log4j
    logger.LogManager.getLogger("org").setLevel(logger.Level.ERROR)
    logger.LogManager.getLogger("akka").setLevel(logger.Level.ERROR)


def _external_libraries(path):
    """
    Returns a comma separated list of all of the *.jar packages found in 'path'
    """

    jars = ",".join(glob.glob(os.path.join(path, "*.jar")))

    logger.debug('External jars:')
    for jar in jars.split(','):
        logger.debug(jar)

    return jars


def _default_spark_configuration():
    """
    Default configuration for spark's unit testing
    All of the external libraries (jars) area also made available to the spark application (set in 'spark.jars')
    """

    conf = SparkConf()
    conf.set("spark.executor.memory", "1g")
    conf.set("spark.cores.max", "2")
    conf.set("spark.app.name", "sparkTestApp")
    return conf


def bootstrap_test_spark_context(conf=None):
    """
    Setup SparkContext
    """
    conf = conf or _default_spark_configuration()
    sc = SparkContext(conf=conf)
    return sc


def bootstrap_test_spark_sql_context(sc=None, conf=None):
    """
    Setup Spark SQLContext
    A SparkContext can be provided, otherwise is created
    """
    sc = sc or bootstrap_test_spark_context(conf)
    return SQLContext(sc)


jars = _external_libraries(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../external-jars"))

os.environ["PYSPARK_SUBMIT_ARGS"] = "--jars '" + jars + "' " + \
                                        "--conf 'spark.driver.extraJavaOptions=-Dderby.system.home=/home/" + os.getenv('USER') +\
                                        "' pyspark-shell"

conf = SparkConf().setAppName("ETL-UnitTesting")
# session = SparkSession.builder \
#         .config(conf=conf) \
#         .config("hive.exec.dynamic.partition", "true") \
#         .config("hive.exec.dynamic.partition.mode", "nonstrict") \
#         .config("spark.sql.orc.impl", "native") \
#         .config("spark.sql.hive.convertMetastoreOrc", "true") \
#         .config("spark.sql.hive.llap", "true")\
#         .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0")\
#         .config("spark.sql.crossJoin.enabled", "true") \
#         .config("hive.tez.container.size", "1024") \
#         .config("spark.sql.hive.hiveserver2.jdbc.url", "jdbc:hive2://localhost:10000/") \
#         .enableHiveSupport() \
#         .getOrCreate()

session = SparkSession.builder \
    .config(conf=conf) \
    .config("hive.exec.dynamic.partition", "true") \
    .config("hive.exec.dynamic.partition.mode", "nonstrict") \
    .config("spark.sql.orc.impl", "native") \
    .config("spark.sql.hive.convertMetastoreOrc", "true") \
    .config("spark.sql.crossJoin.enabled", "true") \
    .config("hive.tez.container.size", "1024") \
    .config("spark.sql.hive.llap", "true") \
    .config("spark.sql.hive.hiveserver2.jdbc.url", "jdbc:hive2://tvms-dhp-dl-wbh0001.dh.boe.bankofengland.co.uk:2181/;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2-interactive") \
    .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0") \
    .enableHiveSupport() \
    .getOrCreate()



hws = HiveWarehouseSession.session(session).build()
sc = session.sparkContext

quiet_py4j(sc)
