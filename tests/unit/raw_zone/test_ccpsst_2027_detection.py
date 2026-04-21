import unittest


class TestCcpsst2027Detection(unittest.TestCase):
    """Unit tests for CCPSST 2027 namespace-based detection logic in raw zone."""

    def _has_xml_namespace(self, xml_contents):
        """Replicate the namespace detection logic from worker.py."""
        contents_check = xml_contents if isinstance(xml_contents, bytes) else xml_contents.encode('utf-8')
        return b'xmlns' in contents_check

    def test_credit_xml_with_namespace_detected_as_credit(self):
        xml_with_namespace = b'<?xml version="1.0"?><Root xmlns="urn:boe:ccp:xsd"><Data/></Root>'
        self.assertTrue(self._has_xml_namespace(xml_with_namespace))

    def test_ccpsst_2027_xml_without_namespace_detected(self):
        xml_without_namespace = b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Root><ReportingHeader/></Root>'
        self.assertFalse(self._has_xml_namespace(xml_without_namespace))

    def test_detection_with_string_input(self):
        xml_str_no_ns = '<?xml version="1.0" encoding="UTF-8"?><Root><ReportingHeader/></Root>'
        self.assertFalse(self._has_xml_namespace(xml_str_no_ns))

    def test_detection_with_string_input_with_namespace(self):
        xml_str_with_ns = '<?xml version="1.0"?><Root xmlns="urn:boe:ccp:xsd"><Data/></Root>'
        self.assertTrue(self._has_xml_namespace(xml_str_with_ns))

    def test_detection_with_bytes_input_no_namespace(self):
        xml_bytes = b'<?xml version="1.0"?>\n<Root>\n  <PrefundedResources/>\n</Root>'
        self.assertFalse(self._has_xml_namespace(xml_bytes))

    def test_detection_with_xmlns_in_attribute_value(self):
        xml_with_ns_attr = b'<Root xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><Data/></Root>'
        self.assertTrue(self._has_xml_namespace(xml_with_ns_attr))

    def test_empty_xml_has_no_namespace(self):
        xml_empty = b'<?xml version="1.0"?><Root/>'
        self.assertFalse(self._has_xml_namespace(xml_empty))


if __name__ == '__main__':
    unittest.main()
