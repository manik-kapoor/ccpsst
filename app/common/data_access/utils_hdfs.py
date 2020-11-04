import os
import subprocess
from subprocess import Popen, PIPE
import datetime

from app.common.constants.date_formats import DATE_FILENAME_FORMAT
from app.common.utils.app_logger import get_logger
from app.common.constants.hdfs_constants import *
from app.common.constants.constants import HDFS, DFS, USER_PERMISSIONS

class_logger = get_logger("etlframework.common.utils_hdfs")


def __is_execute_command_successful(*arguments):
    """
    Method to execute a series of arguments using the subprocess package, it will then wait and
    return the execution code
    :param arguments: The list of arguments to execute
    :return: True if the execution command code was zero False if not
    """
    return Popen(arguments).wait() == 0


def __execute_command_with_redirects(stdin, stdout, stderr, *arguments):
    return Popen(arguments, stdin=stdin, stdout=stdout, stderr=stderr)


def is_hdfs_file_exists(hdfs_file):
    """
    Method to check if an hdfs file exists.
    :param hdfs_file: The path to the HDFS file.
    :return: True if the file exists, False if not.
    """
    return __is_execute_command_successful(hdfs, dfs, test_flag, e_flag, hdfs_file)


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


def is_hdfs_file_path_valid(value):
    """
    Method that checks if an hdfs path exists. This uses the subprocess package, so HDFS needs to be installed on the
    machine where this script is to be used, otherwise an error will occur
    :param value: The hdfs path that was passed as argument
    :return: Return the value if it exists or raise ArgumentError and exit program
    """
    class_logger.info("Checking if " + value + " exists")
    if __is_execute_command_successful(
            hdfs, dfs, ls_directory_flag, os.path.dirname(value)):
        class_logger.info(value + " - HDFS directory exists")
        return True
    else:
        message = value + " - - HDFS directory does not exist"
        class_logger.error(message)
        return False


def append_text_to_file(file_path, msg):
    message_echo = Popen(["echo", msg], stdout=PIPE)
    use_stdin = "-"
    __execute_command_with_redirects(message_echo.stdout, None, None,
                                     hdfs, dfs, append_to_file_flag, use_stdin, file_path)


def execute_hdfs_command(arguments):
    """
    Function to execute an HDFS or Shell command
    :param arguments:
    :return:
    """
    process = subprocess.Popen(args=arguments, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return True if process.wait() == 0 else False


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


def put_file(file_path, hdfs_file_path, remove_local=False):
    """
    Uploads a file to HDFS
    :param file_path: File Path
    :param hdfs_file_path: HDFS File Path
    :param remove_local: Optional parameter to remove the local file
    :return: hdfs command executed
    """
    put = '-put'
    arguments = [HDFS, DFS, put, file_path, hdfs_file_path]

    if remove_local and os.path.isfile(file_path):
        execute_hdfs_command(arguments)
        return os.remove(file_path)

    else:
        return execute_hdfs_command(arguments)


def copy_yarn_logs_to_hdfs(application_id, target_path, target_filename=None, user_permissions=USER_PERMISSIONS):
    """
    Moves the logs managed by the Yarn service of 'applicationId'
    to a specified location in HDFS with specified permissions

    :param application_id is the spark application id
    :param target_path is the HDFS target location for logs
    :param target_filename target file name
    :param user_permissions file permissions for stored unix file
    """

    filename = target_filename or 'yarn-logs_' + datetime.datetime.now().strftime(DATE_FILENAME_FORMAT) + '.log'
    yarn_cmd = ['yarn', 'logs', '-applicationId', application_id, '>>', filename]

    class_logger.info("Getting logs from yarn for application ID '%s'" % application_id)
    class_logger.info("> %s" % " ".join(yarn_cmd))

    subprocess.call(" ".join(yarn_cmd), shell=True)

    class_logger.info("Moving logs from local to HDFS")

    copy_to_remote = ['hdfs', 'dfs', '-put', filename, target_path]
    change_permissions = ['hdfs', 'dfs', '-chmod', user_permissions, os.path.join(target_path, filename)]

    for cmd in [copy_to_remote, change_permissions]:
        class_logger.info("> %s" % " ".join(cmd))
        subprocess.call(" ".join(cmd), shell=True)
