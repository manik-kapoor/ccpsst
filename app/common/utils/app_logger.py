import logging
import os
import sys
from datetime import datetime

from app.common.constants.date_formats import LOG_FORMAT

logging.basicConfig()

generic_logger_name = "unnamed_logger"


def get_logger(name=generic_logger_name):
    """
    Return a logger with the specified name, creating it if necessary. The default value for the log name is
    "generic_alfred_logger".

    Only outputs log to Stream/Console, hence otherwise please use the initialize_logging() method for logging to
    file logs.

    - :param name: name of logging object (to be printed as a part of log output). Default="generic_alfred_logger"
    - :return: logger, simple logging object
    """
    logger = logging.getLogger(name)

    logger.addHandler(console_handler(log_formatter()))

    return logger


def initialize_logger(log_location, logger_name, log_level=logging.INFO):
    """
    Initialize logger and writes the output to a specific location
    :param log_location: Log location
    :param logger_name: Logger name
    :param log_level: Log level
    :return: Logger
    """
    logger = get_logger(logger_name)
    logger.setLevel(log_level)
    formatter = logging.Formatter(LOG_FORMAT)
    handler = file_handler(formatter, log_location)
    logger.addHandler(handler)
    return logger


def initialize_logging(spark_app_name,
                       local_log_path,
                       log_filename=None,
                       log_level=logging.DEBUG,
                       third_party_loggers=None,
                       workflow_name=None,
                       workflow_id=None,
                       workflow_instance_id=None):
    """
    Return two loggers for state and execution logging.
    State logger in order to log high level changes and updates to log (operational status changes).
    Execution logger in order to log low level output from executing code.

    By default this will output logging to console/stream and a log file. If no filename suggested then, the default
    logging filename will be chosen.

    - :param spark_app_name: name of spark application and/or project.
    - :param local_log_path: absolute path to where log file should be saved.
    - :param log_filename: name of log file produced.
    - :param log_level: log level object from logging library (e.g. logging.DEBUG). Default is DEBUG level.
    - :param third_party_loggers: (optional) if any other loggers exist in spark app, this will ensure their log output
    matches overall format, log level and to the same console or log file. Please note this should be the name of the
    logger(s).
    - :param workflow_name: (optional) name of bedrock workflow.
    - :param workflow_id: (optional) unique id of bedrock workflow.
    - :param workflow_instance_id: (optional) instance id of bedrock workflow.
    - :return:state_logger, exec_logger: two logging objects
    """

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """
        ## Circular class dependency issue here where the functions from util_functions cannot be used. ##
        from app.common.utils.util_functions import not_none, not_empty
        return (
                not_none(param=spark_app_name) and
                not_none(param=local_log_path) and
                not_empty(param=spark_app_name) and
                not_empty(param=local_log_path)
        )

    def create_loggers():

        state_logger = logging.getLogger('State')
        exec_logger = logging.getLogger('Execution')

        if not third_party_loggers:
            third_party_found_loggers = []
        else:
            third_party_found_loggers = [logging.getLogger(logger) for logger in third_party_loggers]

        loggers = [state_logger, exec_logger] + third_party_found_loggers

        for logger in loggers:
            if isinstance(log_level, str):
                logger.setLevel(log_level.upper())
                continue
            logger.setLevel(log_level)

        formatter = log_formatter(spark_app_name=spark_app_name, log_level=log_level, workflow_name=workflow_name,
                                  workflow_id=workflow_id, workflow_instance_id=workflow_instance_id)
        log_file_handler = file_handler(formatter, local_log_path, log_filename)
        console_print_handler = console_handler(formatter)

        for handler in [log_file_handler, console_print_handler]:
            for logger in loggers:
                logger.addHandler(handler)
                logger.propagate = False
        return state_logger, exec_logger

    return (
        create_loggers()
        if validate_inputs()
        else sys.exit("Function initialize_logging input(s) not in compliance with function requirements.")
    )


def console_handler(formatter):
    """
    Logging handler for output to stream/console.

    - :param formatter: logging formatter object
    - :return:handler: StreamHandler object
    """
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    return handler


def file_handler(formatter, path, filename=None):
    """
    Logging handler for log output to a file.

    - :param formatter: logging formatter object
    - :param path: absolute path to where the log filename needs to be saved.
    - :param filename: (optional) filename for log file. If not set, then default log file name of date will be used.
    - :return:handler: FileHandler object
    """
    if not filename:
        filename = datetime.now().strftime('%Y-%m-%d_%H-%M-%S') + '.log'
    absolute_path_logfile = os.path.join(path, filename)
    handler = logging.FileHandler(absolute_path_logfile)
    handler.setFormatter(formatter)
    return handler


def log_formatter(spark_app_name=generic_logger_name, log_level=logging.DEBUG,
                  workflow_name=None, workflow_id=None, workflow_instance_id=None):
    """
    Return the formatting of how the logger will output logs.
    If anything else but logging.DEBUG, then there will be no details on code execution stack output. Otherwise if
    logging.DEBUG chosen then you will get execution stack output.

    - :param spark_app_name: name of spark application and/or project.
    - :param log_level: log level object from logging library (e.g. logging.DEBUG). Default is DEBUG level.
    - :param workflow_name: (optional) name of bedrock workflow.
    - :param workflow_id: (optional) unique id of bedrock workflow.
    - :param workflow_instance_id: (optional) instance id of bedrock workflow.
    - :return:format_obj: logging.Formatter object
    """
    format_string_config = "%(asctime)s | %(name)s | " + spark_app_name
    simple_string_config = "%(levelname)s | %(message)s"
    debug_string_config = "{%(pathname)s.%(funcName)s:%(lineno)d} | %(levelname)s | %(message)s"
    config_seperator = " | "
    current_config = format_string_config
    if workflow_name is not None:
        current_config = current_config + config_seperator + workflow_name
    if workflow_id is not None:
        current_config = current_config + config_seperator + workflow_id
    if workflow_instance_id is not None:
        current_config = current_config + config_seperator + workflow_instance_id
    if log_level is logging.DEBUG:
        current_config = current_config + config_seperator + debug_string_config
    else:
        current_config = current_config + config_seperator + simple_string_config

    return logging.Formatter(current_config)
