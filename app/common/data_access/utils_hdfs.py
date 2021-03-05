import os
import subprocess

from etl_framework.common.data_access.utils_hdfs import __is_execute_command_successful, is_hdfs_file_exists, \
    execute_hdfs_command
from etl_framework.common.constants.hdfs_constants import *
from etl_framework.common.constants.constants import HDFS, DFS


def is_create_hdfs_file(hdfs_file):
    """
    Method to create an empty HDFS file in the specified path. It returns true if the file exists, therefore its
    directory and name were created.
    :param hdfs_file: Path to the empty HDFS file.
    :return: True if the file exists (was created) False if not.
    """
    return all(
        __is_execute_command_successful(hdfs, dfs, make_directory_flag, p_flag, os.path.dirname(hdfs_file)),
        __is_execute_command_successful(hdfs, dfs, touchz_flag, hdfs_file),
        is_hdfs_file_exists(hdfs_file))


def move(source_path, target_path):
    """
    Moves files from HDFS directory to another directory

    :param source_path:
    :param target_path:
    :return:
    """
    move_command = '-mv'
    arguments = [HDFS, DFS, move_command, source_path, target_path]
    return execute_hdfs_command(arguments)


def file_exists(hdfs_path, file):
    """
    Function to check if a file exists in HDFS

    :param hdfs_path:
    :param file:
    :return:
    """
    list_directory = '-ls'
    arguments = [HDFS, DFS, list_directory, os.path.join(hdfs_path, file)]
    return execute_hdfs_command(arguments)


def get_hdfs_file_contents(input_file):
    """
    Method that returns the contents of a file that is in HDFS.
    :param input_file: The file that was received by the application as an argument
    :return: The input file contents
    """
    show_file_contents = "-cat"
    return subprocess.Popen([HDFS, DFS, show_file_contents, input_file], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE).stdout.read()


def remove_file(hdfs_file_path):
    """
    Removes a specific file from HDFS
    :param hdfs_file_path: File Path
    :return:
    """
    remove = '-rm'
    arguments = [HDFS, DFS, remove, hdfs_file_path]
    return execute_hdfs_command(arguments)
