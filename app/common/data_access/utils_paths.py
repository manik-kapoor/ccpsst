import json
import os
import shutil
import time

from etl_framework.common.utils.app_logger import get_logger

class_logger = get_logger("etlframework.common_app.utils_paths")


def check_file_extension(file_name, extension="zip"):
    """
    Method that checks if a certain file name has a certain extension.

    - :param file_name: The file name
    - :param extension: Extension of the file, zip by default.
    - :return: True if file namehas the extension to find or False if not
    """
    class_logger.debug("Checking if " + file_name + " is a " + extension + " file.")
    return file_name.split(".")[-1] == extension


def change_file_extension(file_name, extension):
    """
    Method that changes the extension of a file name.

    - :param file_name: The file name
    - :param extension: Extension of the file, zip by default.
    - :return: file with new extension
    """
    return file_name.replace(os.path.splitext(file_name)[-1], "." + extension)


def get_file_name_without_extension(path):
    """
    Method that removes the extension from a path.

    - :param path: absolute path to file
    - :return: absolute path without extension
    """
    return os.path.splitext(path)[0]


def get_file_contents(path):
    """
    Method to open a file in case it exists and return its contents.

    - :param path: Path of the file
    - :return: The contents of the file
    """
    class_logger.debug("Getting file contents from file " + path)
    if os.path.isfile(path):
        with open(path) as current_file:
            return current_file.read()
    else:
        return None


def copy_file_locally(input_file, destination_directory):
    """
    Method that copies a file to a directory.

    - :param input_file: The file to copy.
    - :param destination_directory: The destination directory.
    - :return: True if the file was copied, false if not.
    """
    if os.path.exists(input_file):
        os.mkdir(destination_directory) if not os.path.exists(destination_directory) else None
        destination = destination_directory + os.path.basename(input_file)
        shutil.copyfile(input_file, destination)
        return os.path.exists(destination)
    else:
        return False


def get_current_size(filename):
    """
    Method that return the size of the filename
    :param filename: The file path
    :return: Current size
    """
    return os.stat(filename).st_size if os.path.isfile(filename) else None



def delete_local_directory(path):
    """
    Method that deletes a local directory if it exists
    - :param path: The path to delete
    """
    class_logger.debug("Deleting directory " + path)
    shutil.rmtree(path) if os.path.exists(path) else None


def get_file_basename(path):
    """
    Method that gets the basename of a path.

    - :param path: The path to get the basename from.
    - :return: The file basename.
    """
    class_logger.debug("Getting basename from " + path)
    file_basename = os.path.basename(path)
    class_logger.debug("File basename is " + file_basename)
    return file_basename


def write_to_file(destination_path, file_contents, file_name, write_mode="w"):
    """
    Method that writes file contents to destination file.
    :param destination_path: Path to write the file to
    :param file_contents: Contents of the file
    :param file_name: The name of the file to be written
    :param write_mode: The mode of writing, default is "w"
    :return:
    """
    target_path = os.path.join(destination_path, file_name)
    open(target_path, write_mode).write(file_contents)


def exists(path):
    if os.path.exists(path):
        class_logger.info("Path '{}' exists".format(path))
        return True
    else:
        class_logger.info("Path '{}' does not exist".format(path))
        return False


# Adapted from https://stackoverflow.com/a/31359300
def is_file_downloaded(file_path, secs_to_wait_between_checks=10):
    """
    Method that checks if a file has been downloaded, it will wait for time_to_wait_between_checks seconds and
    compare size, if its different then it will wait time_to_wait_between_checks again until the size is equal.
    :param secs_to_wait_between_checks: Time to wait between size checks
    :param file_path: The path of the file
    :return: True if file has been downloaded False if not
    """
    class_logger.info("Checking if file has been downloaded")
    file_one = os.stat(file_path)
    class_logger.info("File size is " + str(file_one.st_size))
    time.sleep(secs_to_wait_between_checks)
    while True:
        file_two = os.stat(file_path)
        class_logger.info("File size is " + str(file_two.st_size))
        diff = file_two.st_size - file_one.st_size
        class_logger.info("Difference if file size is " + str(diff))
        if diff == 0:
            return True
        else:
            file_one = os.stat(file_path)
            time.sleep(secs_to_wait_between_checks)


def load_json(path):
    """
    Reads the specified file and parses the contents as json.
    :param path: file to be read
    :return: the data from the file.
    """
    class_logger.info("Loading json file: " + path)

    with open(path, "r") as f:
        return json.load(f)
