from datetime import datetime, timedelta

from etl_framework.common.constants.date_formats import DATE_FORMAT, DATE_FILENAME_FORMAT
from etl_framework.common.utils.app_logger import get_logger

class_logger = get_logger("etlframework.common_app.utils_datetime")


def format_datetime(datetime):
    return datetime.replace(microsecond=0)


def get_current_time():
    """
    Method that returns the current time in UTC time

    - :return: The UTC now time
    """
    return str(datetime.utcnow())


def get_quarter_from_date(date):
    """
    Method to get the quarter from a datetime object.

    - :param date: Datetime object.
    - :return: The quarter.
    """
    return (date.month - 1) // 3 + 1


# TODO: rename this - it's not really anything to do with parsing a list of dates.
#       it should also probably be a generator function, rather than creating the
#       entire list up front.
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
        class_logger.error(message)
        raise ValueError(message)

    try:
        start = datetime.strptime(start.strip(), '%Y-%m-%d') if start else None
        end = datetime.strptime(end.strip(), '%Y-%m-%d') if end else None
        lst = ([datetime.strptime(i.strip(), '%Y-%m-%d') for i in lst.split(',')]) if lst else None
    except Exception as e:
        message = 'All dates should be in the format %Y-%m-%d'
        class_logger.error(" ".join([message, str(e)]))
        raise ValueError(message, e)

    if lst:
        dates = [d.strftime('%Y-%m-%d') for d in lst]

    elif start and end:
        if end < start:
            message = "'end' date must be after 'start'"
            class_logger.error(message)
            raise ValueError(message)
        delta = end - start
        dates = [(start + timedelta(d)).strftime('%Y-%m-%d') for d in range(delta.days + 1)]

    elif start:
        dates = [start.strftime('%Y-%m-%d')]

    else:
        date = datetime.today() - timedelta(days=int(default_lag))
        dates = [date.strftime('%Y-%m-%d')]

    return dates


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

