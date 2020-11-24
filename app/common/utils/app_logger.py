import logging


def console_handler(formatter):
    """
    Logging handler for output to stream/console.

    - :param formatter: logging formatter object
    - :return:handler: StreamHandler object
    """
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    return handler


def log_formatter():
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
    return logging.Formatter('%(name)s | %(asctime)s | p%(process)s {%(pathname)s:%(lineno)d} %(levelname)s | %(message)s')


def get_logger(name):
    """
    Return a logger with the specified name, creating it if necessary. The default value for the log name is
    "generic_alfred_logger".

    Only outputs log to Stream/Console, hence otherwise please use the initialize_logging() method for logging to
    file logs.

    - :param name: name of logging object (to be printed as a part of log output). Default="generic_alfred_logger"
    - :return: logger, simple logging object
    """
    logger = logging.getLogger(name)
    formatter = log_formatter()
    handler = console_handler(formatter)
    logger.addHandler(handler)
    logger.propagate = False
    return logger
