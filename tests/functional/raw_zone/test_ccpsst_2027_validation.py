import os
import unittest

from lxml import etree

path = os.path.abspath(os.path.dirname(__file__))
xsd_path = os.path.join(os.path.dirname(path), '..', '..', 'app', 'raw_zone', 'resources', 'ccpsst_2027_schema.xsd')
fixture_path = os.path.join(path, 'resources', 'ccpsst_v_0_2_4.xml')


class TestCcpsst2027XsdValidation(unittest.TestCase):
    """Functional tests that validate sample XML against the CCPSST 2027 XSD."""

    @classmethod
    def setUpClass(cls):
        with open(xsd_path, 'r') as f:
            xsd_doc = etree.parse(f)
        cls.schema = etree.XMLSchema(xsd_doc)

    def test_valid_ccpsst_xml_passes_xsd_validation(self):
        with open(fixture_path, 'rb') as f:
            xml_doc = etree.parse(f)
        is_valid = self.schema.validate(xml_doc)
        self.assertTrue(is_valid, msg=str(self.schema.error_log))

    def test_invalid_xml_fails_xsd_validation(self):
        invalid_xml = b'<?xml version="1.0"?><Root><UnknownElement>bad</UnknownElement></Root>'
        xml_doc = etree.fromstring(invalid_xml)
        is_valid = self.schema.validate(xml_doc)
        self.assertFalse(is_valid)

    def test_fixture_xml_has_no_namespace(self):
        with open(fixture_path, 'rb') as f:
            contents = f.read()
        self.assertNotIn(b'xmlns', contents)

    def test_xsd_file_exists(self):
        self.assertTrue(os.path.isfile(xsd_path))


if __name__ == '__main__':
    unittest.main()
