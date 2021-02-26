import os
import os.path
import unittest
from etl_framework.common.utils.util_functions import get_file_contents
from etl_framework.common.utils.xml_utilities.general_functions import get_xsd_object_from_xsd_file, get_xml_object_from_raw_input
from etl_framework.common.utils.xml_utilities.validation_functions import get_xsd_error_log, is_xml_valid_against_xsd


class TestValidationFunctions(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        pass

    @classmethod
    def tearDownClass(cls):
        pass

    def test_get_xsd_error_log_given_xsd_object_and_invalid_xml_should_return_error_list(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xsd_path = os.path.join(my_path, "resources/test_validation_functions/test.xsd")
        xsd = get_xsd_object_from_xsd_file(xsd_path=xsd_path)
        xml_path = os.path.join(my_path, "resources/test_validation_functions/invalid_test_file.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        xsd.validate(xml)
        result = get_xsd_error_log(xsd)
        expected_error = "Error in line 5 with message Element 'order': No matching global declaration available for the validation root."
        self.assertEqual(expected_error, result[0])

    def test_get_xsd_error_log_given_xsd_object_and_valid_xml_should_return_empty_error_list(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xsd_path = os.path.join(my_path, "resources/test_validation_functions/test.xsd")
        xsd = get_xsd_object_from_xsd_file(xsd_path=xsd_path)
        xml_path = os.path.join(my_path, "resources/test_validation_functions/test.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        xsd.validate(xml)
        result = get_xsd_error_log(xsd)
        self.assertEqual(len(result), 0)

    def test_is_xml_valid_against_xsd_given_valid_re_xml_and_xsd_should_return_true(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xsd_path = os.path.join(my_path, "resources/test_validation_functions/review_and_evaluation/csdr_review_evaluation_entry_schema.xsd")
        xsd = get_xsd_object_from_xsd_file(xsd_path=xsd_path)
        xml_path = os.path.join(my_path, "resources/test_validation_functions/review_and_evaluation/review _and_evaluation_sample_report.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        result = is_xml_valid_against_xsd(xsd, xml)
        self.assertTrue(result)

    def test_is_xml_valid_against_xsd_given_invalid_re_xml_and_xsd_should_return_false(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xsd_path = os.path.join(my_path, "resources/test_validation_functions/review_and_evaluation/csdr_review_evaluation_entry_schema.xsd")
        xsd = get_xsd_object_from_xsd_file(xsd_path=xsd_path)
        xml_path = os.path.join(my_path, "resources/test_validation_functions/review_and_evaluation/review _and_evaluation_sample_report_invalid.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        result = is_xml_valid_against_xsd(xsd, xml)
        self.assertFalse(result)
