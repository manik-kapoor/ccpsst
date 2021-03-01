import re
from string import lower

from app.common.constants import regex_constants as regex
from etl_framework.common.utils.util_functions import log


def extract_ccp_identity_from_filename(submission_file_name):
    """
    :param submission_file_name: Name of the current submission file under processing
    :return: ccp_from_filename_dict, Dictionary of values to uniquely identify a CCP
    """
    ccp_from_filename_dict = {
        'CCP_LEI': re.search(regex.CCPLEI_REGEX, submission_file_name).groups()[0],
        'REFERENCE': re.findall(regex.REFERENCE_REGEX, submission_file_name)[0],
        'DATASET_NAME': '' if re.search(regex.DATASET_REGEX, submission_file_name) is None else
        re.search(regex.DATASET_REGEX, submission_file_name).groups()[0],
        'VERSION': int(re.search(regex.VERSION_REGEX, submission_file_name).groups()[0])
    }

    return ccp_from_filename_dict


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
