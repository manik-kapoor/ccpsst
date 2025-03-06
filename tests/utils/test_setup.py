import os

import etl_framework.common.data_access.utils_hdfs as utils_hdfs
from etl_framework.common.constants.hdfs_constants import hdfs, dfs, rm_flag, skip_trash_flag, recursive_flag, \
    force_flag


def get_xml_jars_for_tests():
    """
    Returns list of jars needed for xml tests
    """
    base_path = os.path.abspath(os.path.dirname(__file__))
    jar_path = os.path.join(base_path, "resources/spark-xml_2.10-0.4.1.jar")
    return [jar_path]


def clean_hdfs_test_resources(hdfs_dir="./*"):
    """
    Clear down HDFS test folders at the user default ./ location
    """
    utils_hdfs.execute_hdfs_command(
        arguments=[hdfs, dfs, rm_flag, skip_trash_flag, recursive_flag, force_flag, hdfs_dir])


def create_database(hc, database):
    """
    Creates a database in hive if it does not already exist.
    :param hc: The hive warehouse session.
    :param database: The name of the database.
    """

    hc.executeUpdate("CREATE DATABASE IF NOT EXISTS {0}".format(database))
