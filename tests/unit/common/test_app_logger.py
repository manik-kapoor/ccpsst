import os
import shutil
import re
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.app_logger import get_logger, initialize_logging, \
    file_handler, log_formatter, generic_logger_name
from etl_framework.common.constants.regex_constants import YYYY_MM_DD_HH_MM_SS_REGEX
from logging import getLogger, StreamHandler, DEBUG, INFO, ERROR, WARN, Formatter, LogRecord


cwd_path = os.path.abspath(os.path.dirname(__file__))
test_directory_path = "resources/test_app_logger"
abs_test_directory_path = os.path.join(cwd_path, test_directory_path)


class TestAppLogger(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        if os.path.exists(abs_test_directory_path):
            shutil.rmtree(abs_test_directory_path)

        os.mkdir(abs_test_directory_path)

    @classmethod
    def tearDownClass(cls):
        if os.path.exists(abs_test_directory_path):
            shutil.rmtree(abs_test_directory_path)

    @staticmethod
    def strip_time_from_log_output(log_message):
        return re.sub(YYYY_MM_DD_HH_MM_SS_REGEX, '', log_message)

    def test_get_logger_when_name_provided(self):
        test_name = "test_get_logger_name_provided"
        expected = getLogger(test_name)
        self.assertEquals(expected.name, test_name)
        actual = get_logger(test_name)
        self.assertEqual(expected, actual)

    def test_get_logger_when_name_not_provided(self):
        expected = getLogger(generic_logger_name)
        actual = get_logger()
        self.assertEqual(expected, actual)

    def test_get_logger_check_console_handler(self):
        test_logger = get_logger(name="test_get_logger_check_consoler_handler")
        self.assertEquals(len(test_logger.handlers), 1)
        self.assertTrue(isinstance(test_logger.handlers[0], StreamHandler))

    def test_initialize_logging_for_required_inputs(self):
        self.assertRaises(SystemExit, initialize_logging, spark_app_name="test_initialize_logging_for_required_inputs",
                          local_log_path=None)
        self.assertRaises(SystemExit, initialize_logging, spark_app_name=None,
                          local_log_path="test_initialize_logging_for_required_inputs")
        self.assertRaises(SystemExit, initialize_logging, spark_app_name=None, local_log_path=None)
        self.assertRaises(SystemExit, initialize_logging, spark_app_name="",
                          local_log_path=None)
        self.assertRaises(SystemExit, initialize_logging, spark_app_name=None,
                          local_log_path="")
        self.assertRaises(SystemExit, initialize_logging, spark_app_name="", local_log_path="")

    def test_initialize_logging_for_log_level_inputs(self):
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path)
        self.assertEquals(actual_state.level, DEBUG)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level=DEBUG)
        self.assertEquals(actual_state.level, DEBUG)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level=INFO)
        self.assertEquals(actual_state.level, INFO)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level=WARN)
        self.assertEquals(actual_state.level, WARN)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level=ERROR)
        self.assertEquals(actual_state.level, ERROR)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level="DEBUG")
        self.assertEquals(actual_state.level, DEBUG)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level="info")
        self.assertEquals(actual_state.level, INFO)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level="WaRn")
        self.assertEquals(actual_state.level, WARN)
        actual_state, actual_exec = initialize_logging("test_initialize_logging_for_log_level_inputs",
                                                       abs_test_directory_path, log_level="ErroR")
        self.assertEquals(actual_state.level, ERROR)

    def test_initialize_logging_for_third_party_loggers_when_log_level_changed(self):
        test_name_for_logger1 = "test_initialize_logging_for_third_party_loggers1"
        third_party_logger1 = getLogger(test_name_for_logger1)
        third_party_logger1.level = DEBUG
        test_name_for_logger2 = "test_initialize_logging_for_third_party_loggers2"
        third_party_logger2 = getLogger(test_name_for_logger2)
        third_party_logger2.level = INFO
        third_party_loggers_list = [third_party_logger1.name, third_party_logger2.name]
        _, _ = initialize_logging(spark_app_name="test_initialize_logging", local_log_path=abs_test_directory_path,
                                  log_filename="test_initialize_logging.log", log_level=WARN,
                                  third_party_loggers=third_party_loggers_list)
        self.assertEquals(third_party_logger1.level, WARN)
        self.assertEquals(third_party_logger1.level, WARN)
        _, _ = initialize_logging(spark_app_name="test_initialize_logging", local_log_path=abs_test_directory_path,
                                  log_filename="test_initialize_logging.log", log_level=ERROR,
                                  third_party_loggers=third_party_loggers_list)
        self.assertEquals(third_party_logger1.level, ERROR)
        self.assertEquals(third_party_logger1.level, ERROR)

    def test_initialize_logging_for_third_party_loggers_when_handlers_added(self):
        test_name_for_logger1 = "test_initialize_logging_for_third_party_loggers1"
        third_party_logger1 = getLogger(test_name_for_logger1)
        third_party_logger1.level = DEBUG
        test_name_for_logger2 = "test_initialize_logging_for_third_party_loggers2"
        third_party_logger2 = getLogger(test_name_for_logger2)
        third_party_logger2.level = INFO
        third_party_loggers_list = [third_party_logger1.name, third_party_logger2.name]
        _, _ = initialize_logging(spark_app_name="test_initialize_logging", local_log_path=abs_test_directory_path,
                                  log_filename="test_initialize_logging.log", log_level=WARN,
                                  third_party_loggers=third_party_loggers_list)
        actual1 = len(third_party_logger1.handlers)
        actual2 = len(third_party_logger2.handlers)
        expected = 2
        self.assertEquals(expected, actual1)
        self.assertEquals(expected, actual2)

    def test_initialize_logging_local_log_file_created(self):
        _, _ = initialize_logging(spark_app_name="test_initialize_logging", local_log_path=abs_test_directory_path,
                                  log_filename="test_initialize_logging.log")
        self.assertTrue(os.path.exists(os.path.join(abs_test_directory_path, "test_initialize_logging.log")))

    def test_log_formatter_when_no_inputs_given(self):
        log_record = LogRecord(name="test", level=INFO, pathname=None, lineno=0,
                               msg="test_log_output", args=[], exc_info=None, func=None)
        test_formatter = log_formatter()
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | {None.None:0} | INFO | test_log_output" % generic_logger_name
        self.assertEquals(expected, actual)

    def test_log_formatter_when_name_given(self):
        log_record = LogRecord(name="test", level=INFO, pathname=None, lineno=0,
                               msg="test_log_output", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(spark_app_name="test_log_formatter_when_name_given")
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | test_log_formatter_when_name_given | {None.None:0} | INFO | test_log_output"
        self.assertEquals(expected, actual)

    def test_log_formatter_when_log_level_given(self):
        log_record = LogRecord(name="test", level=INFO, pathname=None, lineno=0,
                               msg="test_log_output1", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=INFO)
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | INFO | test_log_output1" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=WARN, pathname=None, lineno=0,
                               msg="test_log_output2", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=WARN)
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | WARNING | test_log_output2" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=ERROR, pathname=None, lineno=0,
                               msg="test_log_output3", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=ERROR)
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | ERROR | test_log_output3" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=DEBUG, pathname=None, lineno=0,
                               msg="test_log_output4", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=DEBUG)
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | {None.None:0} | DEBUG | test_log_output4" % generic_logger_name
        self.assertEquals(expected, actual)

    def test_log_formatter_when_optional_inputs_given(self):
        log_record = LogRecord(name="test", level=DEBUG, pathname=None, lineno=0,
                               msg="test_log_output1", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=DEBUG, workflow_name="test_log_formatter_when_optional_inputs_given")
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | test_log_formatter_when_optional_inputs_given | {None.None:0} | DEBUG | test_log_output1" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=DEBUG, pathname=None, lineno=0,
                               msg="test_log_output2", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=DEBUG, workflow_name="test_log_formatter_when_optional_inputs_given",
                                       workflow_id="01")
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | test_log_formatter_when_optional_inputs_given | 01 | {None.None:0} | DEBUG | test_log_output2" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=DEBUG, pathname=None, lineno=0,
                               msg="test_log_output3", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=DEBUG, workflow_name="test_log_formatter_when_optional_inputs_given",
                                       workflow_id="02", workflow_instance_id="9999")
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | test_log_formatter_when_optional_inputs_given | 02 | 9999 | {None.None:0} | DEBUG | test_log_output3" % generic_logger_name
        self.assertEquals(expected, actual)
        log_record = LogRecord(name="test", level=DEBUG, pathname=None, lineno=0,
                               msg="test_log_output4", args=[], exc_info=None, func=None)
        test_formatter = log_formatter(log_level=DEBUG, workflow_id="01", workflow_instance_id="9999")
        actual = self.strip_time_from_log_output(test_formatter.format(log_record))
        expected = " | test | %s | 01 | 9999 | {None.None:0} | DEBUG | test_log_output4" % generic_logger_name
        self.assertEquals(expected, actual)

    def test_file_handler_if_local_log_file_is_created(self):
        test_formatter = Formatter("%(levelname)s | %(message)s")
        test_handler = file_handler(formatter=test_formatter, path=abs_test_directory_path,
                                    filename="test_file_handler_if_local_log_file_is_created.log")
        self.assertTrue(os.path.exists(os.path.join(abs_test_directory_path,
                                                    "test_file_handler_if_local_log_file_is_created.log")))

    def test_file_handler_when_filename_not_given(self):
        abs_specific_test_directory_path = os.path.join(abs_test_directory_path,
                                                        "test_file_handler_when_filename_not_given")
        if os.path.exists(abs_specific_test_directory_path):
            shutil.rmtree(abs_specific_test_directory_path)
        os.mkdir(abs_specific_test_directory_path)
        test_formatter = Formatter("%(levelname)s | %(message)s")
        test_handler = file_handler(formatter=test_formatter, path=abs_specific_test_directory_path)
        actual = len(os.listdir(abs_specific_test_directory_path))
        expected = 1
        if os.path.exists(abs_specific_test_directory_path):
            shutil.rmtree(abs_specific_test_directory_path)
        self.assertEquals(expected, actual)
