import os
import zipfile
from string import lower

from etl_framework.common.utils.util_functions import log


def get_source_zip_file(path):
    """
    Method to get a zip file object from a path if it exists, otherwise it will exit the program with an error
    :param path: Path of the zip file
    :return: Zip file object if it exists
    """
    log.info("Returning zipfile object from file " + path)
    return zipfile.ZipFile(path) if os.path.exists(path) else None


def is_file_in_zip(zip_file, file_extension, folder=None):
    """
    Method that checks if a certain type of file exists inside the zip file
    :param zip_file: The zip file object
    :param file_extension: Type of file to find inside the zip file
    :param folder: Optional parameter to check a specific folder within the zip file
    :return: True if file_extension is inside the zip file False if not
    """
    log.info("Checking if file is inside zip file.")
    if folder:
        return any(file_extension in x for x in filter(lambda x: folder in x, zip_file.namelist()))
    else:
        return any(file_extension in x for x in zip_file.namelist())

def get_contents_from_file_inside_zip(zip_file, extension='manifest'):
    """
    Function to return the contents of a file with a specific extension inside a zip as a string

    :param zip_file: Zip File
    :param extension: File extension of the file to read
    :return: Contents of the file
    """
    return zip_file.read(get_file_name_from_zip_file(zip_file, extension))


def get_file_name_from_zip_file(zip_file, file_extension=".manifest"):
    """
    Method that get the file name of a certain type of file from the zip file
    :param zip_file: The zip file object
    :param file_extension: The file type to search for
    :return: The file name
    """
    log.info("Getting file name with extension " + file_extension + " from inside the zip file.")
    file_name = "".join(s for s in zip_file.namelist() if file_extension in s)
    log.info("File name is " + file_name)
    return file_name


def get_file_path_from_folder_in_zip(zip_file, folder, extension, get_all_files=False):
    """
    Method that gets a file path from a certain folder with a certain extension from a zip file, it gets the first
    path that it finds.
    :param zip_file: The zip file object
    :param folder: The folder to search in
    :param extension: Extension of the file to search for.
    :param get_all_files: return all the files from folder.
    :return: The file path of the found file or empty string if not found.
    """
    files_inside_zip = zip_file.namelist()
    files = filter(lambda file_path: lower(file_path.split(".")[-1]) == extension and folder in file_path,
                   files_inside_zip)
    log.info("Returning file path")
    if get_all_files:
        return files
    return files[0] if len(files) == 1 else ""
