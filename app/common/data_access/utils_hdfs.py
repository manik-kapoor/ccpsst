import os
import re
from collections import namedtuple
from subprocess import check_output, PIPE, Popen

from etl_framework.common.constants.constants import HDFS, DFS
from etl_framework.common.constants.hdfs_constants import *
from etl_framework.common.data_access.utils_hdfs import execute_hdfs_command

DirectoryItem = namedtuple("DirectoryItem",
                           ["permissions", "num_replicas", "owner", "group", "size",
                            "modified_date", "modified_time", "name"])


def move(source_path, target_path):
    """
    Moves files from HDFS directory to another directory

    :param source_path: source hdfs path
    :param target_path:target hdfs path
    :return:True if process completes, False if not.
    """
    move_command = '-mv'
    arguments = [HDFS, DFS, move_command, source_path, target_path]
    return execute_hdfs_command(arguments)


def file_exists(hdfs_path, file_name):
    """
    Function to check if a file exists in HDFS

    :param hdfs_path: hdfs path
    :param file_name: file to check for
    :return: True if the file exists, False if not.
    """
    list_directory = '-ls'
    arguments = [HDFS, DFS, list_directory, os.path.join(hdfs_path, file_name)]
    return execute_hdfs_command(arguments)


def get_hdfs_file_contents(input_file):
    """
    Method that returns the contents of a file that is in HDFS.
    :param input_file: The file that was received by the application as an argument
    :return: The input file contents
    """
    show_file_contents = "-cat"
    return Popen([HDFS, DFS, show_file_contents, input_file], stdout=PIPE,
                 stderr=PIPE).stdout.read()


def remove_file(hdfs_file_path):
    """
    Removes a specific file from HDFS
    :param hdfs_file_path: File Path
    :return: True if process completes, False if not.
    """
    remove = '-rm'
    arguments = [HDFS, DFS, remove, hdfs_file_path]
    return execute_hdfs_command(arguments)


def list_folder(dir_path):
    """
    Retrieves the directory listing of the supplied path.
    :param dir_path:
    :return: the directory entries
    :rtype: List[DirectoryItem]
    """

    # First line is "Found n items", last line is empty due to trailing newline. Ignore these
    lines = check_output([hdfs, dfs, ls_directory_flag, dir_path]).split("\n")[1:-1]
    items = [re.split(r"\s+", line) for line in lines]

    return [DirectoryItem(*x) for x in items]
