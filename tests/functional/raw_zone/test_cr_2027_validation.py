import os
import unittest

from etl_framework.common.utils.xml_utilities.general_functions import (
    get_xml_object_from_raw_input, get_xsd_object_from_xsd_contents
)
from etl_framework.common.utils.xml_utilities.validation_functions import is_xml_valid_against_xsd

path = os.path.abspath(os.path.dirname(__file__))
xsd_path = os.path.join(os.path.dirname(path), '..', '..', 'app', 'raw_zone', 'resources', 'cr_2027_schema.xsd')
fixture_path = os.path.join(path, 'resources', 'cr_2027_v_0_2_4.xml')
invalid_lei_fixture_path = os.path.join(path, 'resources', 'cr_2027_invalid_lei.xml')


class TestCr2027XsdValidation(unittest.TestCase):
    """Functional tests that validate sample XML against the CR 2027 XSD."""

    @classmethod
    def setUpClass(cls):
        with open(xsd_path, 'r') as f:
            xsd_contents = f.read()
        cls.xsd = get_xsd_object_from_xsd_contents(xsd_contents)

    def test_valid_cr_2027_xml_passes_xsd_validation(self):
        with open(fixture_path, 'rb') as f:
            xml_contents = f.read()
        xml_doc = get_xml_object_from_raw_input(xml_contents)
        is_valid = is_xml_valid_against_xsd(self.xsd, xml_doc)
        self.assertTrue(is_valid)

    def test_invalid_xml_fails_xsd_validation(self):
        invalid_xml = b'<?xml version="1.0"?><Root><UnknownElement>bad</UnknownElement></Root>'
        xml_doc = get_xml_object_from_raw_input(invalid_xml)
        is_valid = is_xml_valid_against_xsd(self.xsd, xml_doc)
        self.assertFalse(is_valid)

    def test_fixture_xml_has_no_namespace(self):
        with open(fixture_path, 'rb') as f:
            contents = f.read()
        self.assertNotIn(b'xmlns', contents)

    def test_xsd_file_exists(self):
        self.assertTrue(os.path.isfile(xsd_path))

    def test_invalid_lei_fails_xsd_validation(self):
        with open(invalid_lei_fixture_path, 'rb') as f:
            xml_contents = f.read()
        xml_doc = get_xml_object_from_raw_input(xml_contents)
        is_valid = is_xml_valid_against_xsd(self.xsd, xml_doc)
        self.assertFalse(is_valid)


if __name__ == '__main__':
    unittest.main()
