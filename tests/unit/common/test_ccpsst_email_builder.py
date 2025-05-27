import unittest

from app.common.utils.ccpsst_email_builder import build_email_message, build_email_subject


class TestCCPSSTEmailBuilder(unittest.TestCase):

    def test_build_email_subject(self):
        expected = "CCPSST[dev] - CCPSSTL - Raw Zone Failed"
        actual = build_email_subject('dev', 'CCPSSTL', 'Raw Zone')
        self.assertEquals(expected, actual)

    def test_build_email_body_with_xml_file_name(self):
        expected = 'Dataset name: CCPSSTL\n\nBeeds File name: SPV_1234_ABCD.zip\n\nXML File Name: ' \
                   'CMECE_1234_2020.xml\n\nUnit testing'
        actual = build_email_message('CCPSSTL', 'SPV_1234_ABCD.zip', 'Unit testing', 'CMECE_1234_2020.xml')
        self.assertEquals(expected, actual)

    def test_build_email_body_without_xml_file_name(self):
        expected = 'Dataset name: CCPSSTL\n\nBeeds File name: SPV_1234_ABCD.zip\n\nUnit testing'
        actual = build_email_message('CCPSSTL', 'SPV_1234_ABCD.zip', 'Unit testing')
        self.assertEquals(expected, actual)
