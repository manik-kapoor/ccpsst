from io import BytesIO
import os
from string import lower
import zipfile

from etl_framework.common.utils.app_logger import get_logger
from etl_framework.common.data_access.utils_paths import change_file_extension, write_to_file

class_logger = get_logger("etlframework.common_app.utils_zip")


def is_zip_file_healthy(path):
    """
    Method that checks if a zip file is healty or not using Python's testzip() method
    :param path: Path of the zip file
    :return: True if zip file is healthy False if not
    """
    class_logger.info("Checking if zip file is healthy.")
    try:
        error_message = zipfile.ZipFile(path).testzip()

        if error_message is None:
            return True
        else:
            error_message = "First bad file: " + error_message

    except IOError as ex:
        error_message = str(ex)

    class_logger.error("Zip file is not healthy: " + error_message)

    return False


def extract_zip_to_destination_path(zip_file_path, file_to_extract, destination_path):
    """
    Function to extract the contents of a zip file to a destination

    - :param zip_file_path: Path to the zip to extract
    - :param destination_path: Destination path
    - :param file_to_extract: file to extract from the zip file
    """
    return zipfile.ZipFile(zip_file_path).extract(member=file_to_extract,
                                                  path=destination_path) \
        if os.path.exists(destination_path) else None


def extract_file_contents_from_zip_to_destination(zip_file, path_inside_zip, destination_path):
    """
    Method that extracts file from zip file to specified destination.
    :param zip_file: Zip file that contains file to be extracted
    :param path_inside_zip: Path to the file to be extracted
    :param destination_path: Destination path of the extracted file
    :return:
    """
    class_logger.info("Extracting " + path_inside_zip + " to " + destination_path)
    zip_file.extract(member=path_inside_zip, path=destination_path)


def get_source_zip_file(path):
    """
    Method to get a zip file object from a path if it exists, otherwise it will exit the program with an error
    :param path: Path of the zip file
    :return: Zip file object if it exists
    """
    class_logger.info("Returning zipfile object from file " + path)
    return zipfile.ZipFile(path) if os.path.exists(path) else None


def is_file_in_zip(zip_file, file_extension=".manifest"):
    """
    Method that checks if a certain type of file exists inside the zip file
    :param file_extension: Type of file to find inside the zip file
    :param zip_file: The zip file object
    :return: True if file_extension is inside the zip file False if not
    """
    class_logger.info("Checking if manifest file is inside zip file.")
    return any(file_extension in x for x in zip_file.namelist())


def get_manifest_file_name_from_zip_file(zip_file, file_extension=".manifest"):
    """
    Method that get the file name of a certain type of file from the zip file
    :param zip_file: The zip file object
    :param file_extension: The file type to search for
    :return: The file name
    """
    class_logger.info("Getting file name with extension " + file_extension + " from inside the zip file.")
    file_name = "".join(s for s in zip_file.namelist() if file_extension in s)
    class_logger.info("File name is " + file_name)
    return file_name


def get_child_zip_file_path(zip_file):
    """
    Method that gets child zip file if it exists inside the parent zip file
    :param zip_file: The parent zip file
    :return: The child zip file path or empty string if not found
    """
    files_inside_zip = zip_file.namelist()
    zip_files = filter(lambda file_name: file_name.split(".")[-1] == "zip", files_inside_zip)
    class_logger.info("Returning child zip file path")
    return zip_files[0] if len(zip_files) == 1 else ""


def get_file_path_from_folder_in_zip(zip_file, folder, extension):
    """
    Method that gets a file path from a certain folder with a certain extension from a zip file, it gets the first
    path that it finds.
    :param zip_file: The zip file object
    :param folder: The folder to search in
    :param extension: Extension of the file to search for.
    :return: The file path of the found file or empty string if not found
    """
    files_inside_zip = zip_file.namelist()
    files = filter(lambda file_path: lower(file_path.split(".")[-1]) == extension and folder in file_path,
                   files_inside_zip)
    class_logger.info("Returning file path")
    return files[0] if len(files) == 1 else ""


def get_child_zip_file_inside_zip_file(parent_zip_file, child_zip_file_path):
    """
    Method that get the child zip file object from the parent zip file object.
    :param parent_zip_file: Parent zip file object
    :param child_zip_file_path: Path of the child zip file inside the parent zip
    :return: The child zip file object
    """
    class_logger.info("Returning child zip file")
    child_zip_file_data = BytesIO(parent_zip_file.read(child_zip_file_path))
    parent_zip_file.close()
    return zipfile.ZipFile(child_zip_file_data)


def write_file_contents_from_child_zip_to_destination(child_zip_file, file_name, extension, destination_path):
    """
    Method that writes the contents of a file inside a child zip file to a certain file with a name and
    extension and on a specified destination
    :param child_zip_file: Child zip file object
    :param file_name: file name to write to
    :param extension: Extension of the file
    :param destination_path: Destination of the file
    :return:The new file name.
    """
    new_file_name = change_file_extension(file_name, extension)
    class_logger.info("Writing " + new_file_name + " to " + destination_path)
    file_contents = child_zip_file.read(child_zip_file.namelist()[0])
    write_to_file(destination_path, file_contents, new_file_name)
    class_logger.info("Closing child zip file")
    child_zip_file.close()
    return new_file_name


def write_file_contents_from_zip_to_destination(zip_file, path_inside_zip, file_name, destination_path):
    """
    Method that writes the contents of a file inside a zip file to a certain file with a name on a specified destination
    :param zip_file: Zip file object
    :param path_inside_zip: Path of the file inside the zip file
    :param file_name: Destination file name
    :param destination_path: Path where the file will be saved to
    :return:
    """
    class_logger.info("Writing " + file_name + " to " + destination_path)
    file_contents = zip_file.read(path_inside_zip)
    write_to_file(destination_path, file_contents, file_name)


def close_zip_file(zip_file):
    """
    Method to close zip file when no more operations with it are needed
    :param zip_file: The zip file object
    :return:
    """
    class_logger.info("Closing zip file")
    zip_file.close()
