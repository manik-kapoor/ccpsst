from datetime import datetime

from app.common.constants.date_formats import DATE_FORMAT, DATE_FILENAME_FORMAT


def format_datetime(datetime):
    return datetime.replace(microsecond=0)


def convert_datetime_to_string(value, new_format=DATE_FORMAT):
    """
    Given a datetime object, it converts it to a string with the format specified
    :param value: Date string
    :param new_format: New format
    :return: Date string with new format
    """
    return value.strftime(new_format)


def convert_current_timestamp_to_string(new_format=DATE_FILENAME_FORMAT):
    """
    Given a datetime object, it converts it to a string with the format specified
    :param new_format: New format
    :return: Date string with new format
    """
    return convert_datetime_to_string(datetime.now(), new_format)
