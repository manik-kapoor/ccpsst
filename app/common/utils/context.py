from pyspark.sql.session import SparkSession
from pyspark_llap import HiveWarehouseSession
from pyspark import SparkConf, SparkContext, HiveContext


def initialize_spark_context(arguments):
    """
    Custom initialization for the Spark Context
    Hides some details
    """
    conf = SparkConf().setAppName(arguments.app_name)
    sc = SparkContext.getOrCreate(conf=conf)
    sc.setLogLevel('INFO')
    return sc


def initialize_hive_warehouse_session(arguments):
    """
    Custom initialization for the Hive warehouse session
    Hides some details
    :param arguments: arguments object to pass on
    :return: hive warehouse session
    """
    conf = SparkConf().setAppName(arguments.app_name)
    session = SparkSession.builder \
        .config(conf=conf) \
        .config("hive.exec.dynamic.partition", "true") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
        .config("spark.sql.orc.impl", "native") \
        .config("spark.sql.hive.convertMetastoreOrc", "true") \
        .config("hive.stats.fetch.partition.stats", "true") \
        .config("hive.compute.query.using.stats", "true") \
        .config("spark.sql.crossJoin.enabled","true") \
        .config("spark.sql.hive.llap","true") \
        .enableHiveSupport() \
        .getOrCreate()
    hws = HiveWarehouseSession.session(session).build()
    return hws


def initialize_hive_context(sc):
    """
    Custom Hive Context initialization
    Activates Hive dynamic partitioning

    Dynamic Partition (DP) columns: columns whose values are only known at EXECUTION TIME
    """
    hc = HiveContext(sc)

    hc.setConf("spark.sql.hive.convertMetastoreOrc", "false")
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    hc.setConf("hive.stats.fetch.partition.stats", "true")
    hc.setConf("hive.compute.query.using.stats", "true")

    return hc
