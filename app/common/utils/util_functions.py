import itertools
import json
import logging
import math
import os.path
import re
import shutil
import time
import uuid
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import types as T

from etl_framework.common.constants import regex_constants as regex
from etl_framework.common.constants.date_formats import BEDROCK_MASTER_FORMAT, ISO_8601_UTC
from etl_framework.common.constants.regex_constants import BOE_EMAIL_REGEX
from etl_framework.common.utils.error_handler import *

log = logging.getLogger("BOE-UtilFunctions")


def load_json_file_as_dict(path):
    """
    Method to load a json file into a dict object

    - :param path: Path of the json file
    - :return: dict object of the json file
    """
    json_file = load_json_file_raw(path)
    log.debug("Loading json config from file: " + path)
    return json.loads(json_file)


def load_json_file_raw(path):
    """
    Method to load RAW content from JSON file

    - :param path: Path of the json file
    - :return: raw content of the json file or None if the file does not exist.
    """
    log.debug("Opening json file: " + path)
    if os.path.isfile(path):
        with open(path) as json_file:
            return json_file.read()
    else:
        log.error("File " + path + " does not exist")
        return None


def check_if_string_represents_int(string):
    """
    Quick method for checking if a string is holding an int/number.

    - :param string: string type of int number
    - :return: True if int, otherwise False.
    """
    try:
        int(string)
        return True
    except ValueError:
        return False


def function_composition(f, g):
    """
    Binary function composition operator: f after g

    - :param f: The first function.
    - :param g: The second function.
    - :return: The result of f after g.
    """
    return lambda *a, **kw: f(g(*a, **kw))


def get_file_basename(path):
    """
    Method that gets the basename of a path.

    - :param path: The path to get the basename from.
    - :return: The file basename.
    """
    log.debug("Getting basename from " + path)
    file_basename = os.path.basename(path)
    log.debug("File basename is " + file_basename)
    return file_basename


def get_current_time():
    """
    Method that returns the current time in UTC time

    - :return: The UTC now time
    """
    return str(datetime.utcnow())


def delete_local_directory(path):
    """
    Method that deletes a local directory if it exists
    - :param path: The path to delete
    """
    log.debug("Deleting directory " + path)
    shutil.rmtree(path) if os.path.exists(path) else None


def list_product(lists, char_sep="."):
    """
    Method that creates the product of the values of several lists and joins them with a character, the default is "."

    - :param lists: The lists where to use in the product
    - :param char_sep: The character to use to separate the elements of each list
    - :return: The product of all the lists
    """
    log.debug("Getting product of lists %s" % lists)
    return [char_sep.join(col) for col in itertools.product(*lists)]


def flatten_list(list_to_flatten):
    """
    Method to flatmap a list of lists

    - :param list_to_flatten: The list to flatten
    - :return: The flattened list
    """
    log.debug("Flattening list %s" % list_to_flatten)
    return [item for sub_list in list_to_flatten for item in sub_list]


def check_file_extension(file_name, extension="zip"):
    """
    Method that checks if a certain file name has a certain extension.

    - :param file_name: The file name
    - :param extension: Extension of the file, zip by default.
    - :return: True if file name has the extension to find or False if not
    """
    log.debug("Checking if " + file_name + " is a " + extension + " file.")
    return True if file_name.split(".")[-1] == extension else False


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


def get_quarter_from_date(date):
    """
    Method to get the quarter from a datetime object.

    - :param date: Datetime object.
    - :return: The quarter.
    """
    return (date.month - 1) // 3 + 1


def get_file_contents(path):
    """
    Method to open a file in case it exists and return its contents.

    - :param path: Path of the file
    - :return: The contents of the file
    """
    log.debug("Getting file contents from file " + path)
    if os.path.isfile(path):
        with open(path) as current_file:
            return current_file.read()
    else:
        return ""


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


def compose_functions(*fs):
    """
    Method that accepts a variadic argument with functions to be composed.
    f = f1 . f2 (...) . fn

    - :param fs: Variadic functions.
    - :return: The result of all functions composed.
    """
    return reduce(function_composition, fs)


def enum(**enums):
    """
    Helper method to easily create a `Enum`.
    Makes use of Python's `type` function acting as a metaclass,
    i.e. a factory of classes
    http://www.dabeaz.com/py3meta/

    - :param enums: Variadic named parameters to define as enums.
    - :return: The Enum class.
    """
    return type('Enum', (), enums)


def not_none(param):
    """
    Checks if a parameter is not None and writes to log if false

    - :param param: Input parameter to check
    - :return: True if not None and false if None
    """

    if param is not None:
        return True
    else:
        log.error("Error: Input must be different from None")
        return False


def not_empty(param):
    """
    Checks if a parameter is not empty and writes to log if false

    - :param param: Input parameter to check
    - :return: True if not empty and false if empty
    """

    if len(param) != 0:
        return True
    else:
        log.error("Error: Input must not be empty")
        return False


def dynamic_parallelism_factor(number_of_records, avg_record_size=800, desired_partition_size=128e6):
    """
    Since the number of records for each file can have huge variations we need to be able
    to partition the data dynamically, to prevent OOM errors.
    We increase the multiplier for the number of tasks every N records

    'N' is the number of records

    Additionally we need to do the same for the default number of partitions that spark creates
    after a shuffle stage.

    Note that we also need to take into consideration the number of executors and cores / executor
    to determine the optimal number of partitions.

    An heuristic is to point each partition to have around 128 MB of data.
    DESIRED_PARTITION_SIZE is the desired size of each partition that spark processes in each tasks.
    Might be different from the actual block that is written into HDFS

    The default value for average record size is from TR data (bytes)
    Taken across 140 M records
    Taken from 2018-07-24 / 2018-07-31

    AVG_RECORD_SIZE = 800

    The default value for desired partition size is 128 MB which is the default HDFS block size.
    DESIRED_PARTITION_SIZE = 128e6

    - :param number_of_records: The number of records.
    - :param avg_record_size: The average record size.
    - :param desired_partition_size: The desired partition size.
    - :return: The number of partitions needed.
    """
    log.info("Calculating the optimal number of partitions")

    factor = (number_of_records * avg_record_size) / desired_partition_size
    n_partitions = max(int(math.ceil(factor)), 1)

    log.debug("Number of partitions %d" % n_partitions)
    return n_partitions


def retrieve_file_from_directory(file_path, file):
    """
    Function to retrieve a file if it exists in a directory

    - :param file_path: File path to search from
    - :param file: File to search
    - :return: Name of the file
    """
    return file if file in os.listdir(file_path) else None


def retrieve_file_from_directory_with_full_path(file_path, file):
    """
    Function to get the full path to a file if it exists in a directory

    - :param file_path:  File path to search from
    - :param file: File to search
    - :return: Name of the file
    """
    return os.path.join(file_path, retrieve_file_from_directory(file_path, file))


def transform_string_to_raw_string(s):
    """
    Transform a string into a raw string to use in regex expressions for example.

    - :param s: incoming string, can have special characters
    - :return: a raw string that is ready to use in regex
    """
    log.info("Convert a string into a raw string - " + s)
    if isinstance(s, str):
        return s.encode('string-escape')
    elif isinstance(s, unicode):
        return s.encode('unicode-escape')


def get_list_of_values_from_string(strings_to_separate, character_delimiter=","):
    """
    Method to generate a list of elements from a list of delimited string pairs.
    Input: ['key1,val1','key2,val2','key3,val3']
    Output: [ ['key1','val1'] , ['key2','val2'] , ['key3','val3']]

    - :param strings_to_separate: A list of strings, each string contains elements separated by a certain character,
    normally a comma.
    - :param character_delimiter: The character that was used to separate the old and new column name.
    - :return: A list of lists.
    """
    return map(lambda elem: elem.split(character_delimiter), strings_to_separate)


def assert_value(value, message):
    """
    Asserts that a value is not None or other falsey values. Exits the program if the value is falsey.
    :param value: The value to assert.
    :param message: The message to log if the value is falsey.
    """

    try:
        assert value
        return
    except AssertionError:
        error_exit_program(message)


# Adapted from https://stackoverflow.com/a/31359300
def is_file_downloaded(file_path, time_to_wait_between_checks=3, seconds_for_timeout=300):
    """
    Method that checks if a file has been downloaded, it will wait for time_to_wait_between_checks seconds and
    compare size, if its different then it will wait time_to_wait_between_checks again until the size is equal.

    :param file_path: The path of the file
    :param time_to_wait_between_checks: Time to wait between size checks
    :param seconds_for_timeout: Seconds to wait
    :return: True if file has been downloaded False if not
    """
    log.info("Checking if file has been downloaded")
    start_time = time.time()
    file_one = os.stat(file_path)
    log.info("File size is " + str(file_one.st_size))
    timeout = False
    time.sleep(time_to_wait_between_checks)
    while not timeout:
        elapsed_time = time.time() - start_time
        if elapsed_time > seconds_for_timeout:
            timeout = True
        file_two = os.stat(file_path)
        log.info("File size is " + str(file_two.st_size))
        diff = file_two.st_size - file_one.st_size
        log.info("Difference if file size is " + str(diff))
        if diff == 0:
            return True
        else:
            file_one = os.stat(file_path)
            time.sleep(time_to_wait_between_checks)
    return False


def is_email_valid(email_list, regex_pattern=BOE_EMAIL_REGEX):
    """
    Function to match an email agains
    :param email_list:
    :param regex_pattern:
    :return:
    """
    pattern = re.compile(regex_pattern)
    return all([pattern.search(str(email)) for email in email_list])


def extract_integer_from_number_in_string_format(string):
    """
    Method to extract the integer part of a number in string format.
    :param string: The string that contains the number.
    :return: The integer part of the number or None if string is empty.
    """
    return int(float(string)) if string else None


def combine_elements_by_key(dict_element):
    """
    Inverts and groups dictionary keys by values.
    E.g.:
        Input={'2018-10-10':'date', 'cme':'file_type', '2018-10-11':'date'}
        Result=[('date', ['2018-10-10', '2018-10-11']), '(file_type', ['cme'])]

    - :param dict_element: Dictionary to combine
    - :return: list_of_dicts: Inverted and grouped by list
    """
    list_of_dicts = defaultdict(list)
    for k, v in sorted(dict_element.iteritems()):
        list_of_dicts[v].append(k)
    return list_of_dicts


def order_by_key(xs, ys):
    """
    Orders list of tuples [xs] based on [ys]'s order using [xs]'s first element
    E.g.:
        Input=
            xs= [('date', ['2018-10-10', '2018-10-11']), '(file_type', ['cme'])]
            ys= ['file_type', 'date']
        Output = ['(file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]

    - :param xs: List of tuples to order
    - :param ys: List that defines order
    - :return:  Ordered list based on [ys]'s order
    """
    return [(k, xs[k]) for k in ys if k in xs]


def cartesian_product_over_dictionary(xs):
    """
    Generates cartesian product of all elements in list
    E.g.:
        Input= ['(file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]
        Output = [(('file_type', 'cme'), ('date', '2018-10-10')), (('file_type', 'cme'), ('date', '2018-10-11'))]

    - :param xs: List to generate cartesian product
    - :return: Cartesian product of list
    """
    return list(itertools.product(*[zip(itertools.repeat(k), v) for k, v in xs]))


def parse_date_list(start=None, end=None, lst=None, default_lag=None):
    """
    Method that given a start and end date return all the dates between this interval.
    Expected dates format: 'yyyy-MM-dd'.
    'lst' takes precedence over the (start, end) option.

    - :param start: is the initial date to compute the range.
    - :param end: is the upper range limit.
    - :param lst: is a comma separated string list of dates.
    - :param default_lag: is an integer representing the number of days in the past to apply if no date is given.
    - :return: A list of dates between two dates if lst is not given.
    """
    if not any([start, end, lst, default_lag]):
        message = "Some dates must be selected"
        log.error(message)
        raise ValueError(message)

    try:
        start = datetime.strptime(start.strip(), '%Y-%m-%d') if start else None
        end = datetime.strptime(end.strip(), '%Y-%m-%d') if end else None
        lst = ([datetime.strptime(i.strip(), '%Y-%m-%d') for i in lst.split(',')]) if lst else None
    except Exception as e:
        message = 'All dates should be in the format %Y-%m-%d'
        log.error(" ".join([message, str(e)]))
        raise ValueError(message, e)

    if lst:
        dates = [d.strftime('%Y-%m-%d') for d in lst]

    elif start and end:
        if end < start:
            message = "'end' date must be after 'start'"
            log.error(message)
            raise ValueError(message)
        delta = end - start
        dates = [(start + timedelta(d)).strftime('%Y-%m-%d') for d in range(delta.days + 1)]

    elif start:
        dates = [start.strftime('%Y-%m-%d')]

    else:
        date = datetime.today() - timedelta(days=int(default_lag))
        dates = [date.strftime('%Y-%m-%d')]

    return dates


def not_duplicated_dictionary_values(param):
    """
    Checks if a dictionary does not have duplicates and writes to log if false

    - :param param: Parameter to check
    - :return: True if no duplicates found and False if duplicates found
    """

    if len(param.values()) == len(set(param.values())):
        return True
    else:
        log.error("Error: Input param has duplicated values on "
                  + "Original = ["
                  + ", ".join(param.values())
                  + "] | Set = ["
                  + ", ".join(set(param.values())) + "]")
        return False


def has_element_dictionary_key(dictionary, element):
    """
    Checks if a element exists in a dictionary and writes to log if false

    - :param dictionary: Dictionary to check against
    - :param element: Element to check is in dictionary
    - :return: True if exists and false if not
    """

    if element in dictionary:
        return True
    else:
        log.error("Error: Element ["
                  + element
                  + "] does not exists in the dictionary ["
                  + ", ".join(dictionary.keys())
                  + "]")
        return False


def check_if_subset_of_list(xs, ys):
    """
    Checks if all elements of a list exist on another list

    - :param xs: List to check if all elements exists
    - :param ys: List to check on
    - :return: True if all elements exist and false if not
    """
    if set(xs).issubset(ys) and xs:
        return True
    else:
        log.error("Error: All elements of list ["
                  + ", ".join(xs)
                  + "] don't exist in ["
                  + ", ".join(ys)
                  + "]")
        return False


def strftime(inputcol, inputformat, outputformat):
    """
    The method strftime() parses a string representing a time according to a format.

    Returns a new dataframe column that converts a time string 'inputcol'
    with given pattern 'inputformat' to a sql.types.DateType column with the
    desired format 'outputformat'

    >> df = sqlContext.createDataFrame([('2018-01-01',), ('2018-02-03',)], ['date'])
    >> df.show()
    +----------+
    |  date_str|
    +----------+
    |2018-01-01|
    |2018-02-03|
    +----------+
    >> date_op = strftime(inputcol='date_str', inputformat='yyyy-MM-dd', outputformat='yyyy/MM/dd')
    >> res = df.withColumn('date', date_op)
    +----------+----------+
    |  date_str|      date|
    +----------+----------+
    |2018-01-01|2018/01/01|
    |2018-02-03|2018/02/03|
    +----------+----------+

    - :param inputcol: name of the column in the dataframe
    - :param inputformat: the input format of the dates
    - :param outputformat: the output format of the dates once processed
    - :return: Spark operation which can be applied against dataframe
    """
    col = F.col(inputcol) if isinstance(inputcol, basestring) else inputcol
    operation = F.from_unixtime(F.unix_timestamp(col, inputformat), outputformat)
    return operation


def convert_bedrock_date_to_iso(df, column):
    """
    Cast Bedrock Watermark Timestamp format to ISO 8601
    The BR WM format is not easily parsed due to the timezone format being applied
    i.e. 'yyyy-mm-ddhh:mm:ss.ssssss +/-hh:mm.'

    - :param df: (DEPRECATED) dataframe to be altered
    - :param column: name of the column in the dataframe
    - :return: Spark operation which can be applied against dataframe
    """
    pattern = "([\+\-])(\d{2}):(\d{2})"
    replacement = "$1$2$3"
    cleaned = F.regexp_replace(F.col(column), pattern, replacement)
    convert_op = strftime(cleaned, inputformat=BEDROCK_MASTER_FORMAT, outputformat=ISO_8601_UTC)
    return convert_op.cast(T.TimestampType())


def expand_dates_range(dates_list, number_of_days, dtformat='%Y-%m-%d'):
    """
    Given a list of returns an 'expanded' version
    Each date is expanded backwards and forwards 'n' days
    A sorted list is returned with the unique dates

    - :param dates_list: list of dates
    - :param number_of_days: how large to make the window, hence number of days to be expanded either way
    - :param dtformat: format of the dates
    - :return: list of all expanded date windows for supplied dates
    """
    dates = [datetime.strptime(i, dtformat) if isinstance(i, basestring) else i for i in dates_list]
    deltas = [timedelta(days=x) for x in range(number_of_days + 1)]

    backward = [date - delta for delta in deltas for date in dates]
    forward = [date + delta for delta in deltas for date in dates]

    res = [d.strftime('%Y-%m-%d') for d in sorted(list(set(dates + backward + forward)))]
    return res


def check_zip_file_integrity(zip_file_path):
    """
    Function that checks if the zip file is valid by checking the CRC (Cyclical Redundancy Check)
    of its the contents

    - :param zip_file_path: File path
    - :return: True if valid
    """
    return True if zipfile.ZipFile(zip_file_path).testzip() is None else False


def extract_zip_to_destination_path(zip_file_path, file_to_extract, destination_path):
    """
    Function to extract the contents of a zip file to a destination

    - :param zip_file_path: Path to the zip to extract
    - :param destination_path: Destination path
    - :param file_to_extract: file to extract from the zip file
    """
    return zipfile.ZipFile(zip_file_path).extract(member=file_to_extract,
                                                  path=destination_path) if os.path.exists(destination_path) else None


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


def write_data_to_text_file(data, file_name=None, file_mode='w'):
    """
    Method writes data to text file.
    :param data: data to be written to the text file, each line should be an element of a list
    :param file_name: path of the file to be written
    :param file_mode: file mode, how to open a file
    :return: returns the absolute path of the file
    """
    if not file_name:
        file_name = uuid.uuid4().hex + ".txt"
    with open(file_name, file_mode) as f:
        for line in data:
            f.write(line)
            f.write(os.linesep)
    return os.path.abspath(file_name)
