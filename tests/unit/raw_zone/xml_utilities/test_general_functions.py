import os
import os.path
import unittest
from StringIO import StringIO
from lxml import etree

from app.common.utils.util_functions import get_file_contents
from app.raw_zone.xml_utilities.general_functions import get_xml_object_from_raw_input, extract_xsd_version, \
    remove_whitespace_from_xml, save_raw_input_to_xml_file, add_new_tag_to_element_tree,\
    remove_xml_namespace_from_single_tag, remove_xml_namespace_from_xml_tags, pretty_print_xml_object


class TestGeneralFunctions(unittest.TestCase):

    @staticmethod
    def get_xml_object_from_xml_file(test_xml_file="test.xml"):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xml_path = os.path.join(my_path, "resources/test_general_functions/" + test_xml_file)
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        return my_path, test_xml_file, xml

    def test_remove_whitespace_from_xml_given_xml_with_whitespaces_should_remove_them(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xml_path = os.path.join(my_path, "resources/test_general_functions/invalid_test_file.xml")
        xml_contents = get_file_contents(xml_path)
        xml_etree = etree.parse(StringIO(xml_contents))
        tag_to_find = "orderperson"
        result = remove_whitespace_from_xml(xml_etree).findtext(tag_to_find)
        expected_xml_etree = etree.parse(StringIO(xml_contents))
        expected = expected_xml_etree.findtext(tag_to_find).strip()
        self.assertEqual(expected, result)

    def test_add_new_tag_to_element_tree_given_a_tag_and_text_should_return_etree_with_new_element(self):
        my_path, test_xml_file, xml = self.get_xml_object_from_xml_file("text_xml_file_with_parent_and_child.xml")
        tag = "filename"
        parent_tag = "child"
        add_new_tag_to_element_tree(xml, tag, test_xml_file, parent_tag)
        result = xml.getroot().find(parent_tag + "/" + tag).text
        self.assertEqual(test_xml_file, result)

    def test_save_text_to_xml_file_given_xml_text_and_path_should_save_to_file(self):
        my_path, test_xml_file, xml = self.get_xml_object_from_xml_file()
        tag = "filename"
        add_new_tag_to_element_tree(xml, tag, test_xml_file, "shipto")

        path = os.path.join(my_path, "resources/test_general_functions/test_with_filename.xml")
        xml_with_filename_contents = etree.tostring(xml.getroot(), pretty_print=True)
        save_raw_input_to_xml_file(xml_with_filename_contents, path)
        result = get_file_contents(path)
        expected = open(path).read()
        self.assertEqual(expected, result)
        os.remove(path)

    def test_remove_xml_namespace_from_xml_tags_given_element_tree_should_remove_xmlns_from_tags(self):
        my_path, test_xml_file, xml = self.get_xml_object_from_xml_file()
        path = os.path.join(my_path, "resources/test_general_functions/test_with_xmlns_in_tags.xml")
        xml_contents = get_file_contents(path)
        xml = get_xml_object_from_raw_input(xml_contents)
        remove_xml_namespace_from_xml_tags(xml)
        xmlns = "{n1}"
        result = all(map(lambda element: xmlns not in element.tag, xml.iter("*")))
        self.assertTrue(result)

    def test_remove_xml_namespace_from_single_tag_given_tag_with_xmlns_whould_return_tag_without_xmlns(self):
        tag_with_xmlns = "{test1:test2}TagName"
        etree_element = etree.Element(tag_with_xmlns)
        remove_xml_namespace_from_single_tag(etree_element)
        result = etree_element.tag
        expected = "TagName"
        self.assertEqual(expected, result)

    def test_extract_xsd_version(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xml_path = os.path.join(my_path, "resources/test_general_functions/rep001/v02/REP001-Sample-Full-And-Valid.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        actual = extract_xsd_version(xml)
        expected = "2"
        self.assertEqual(actual, expected)

    def test_extract_xsd_version_no_version(self):
        my_path = os.path.abspath(os.path.dirname(__file__))
        xml_path = os.path.join(my_path, "resources/test_general_functions/REP001-no-version.xml")
        xml_contents = get_file_contents(xml_path)
        xml = get_xml_object_from_raw_input(xml_contents)
        actual = extract_xsd_version(xml)
        self.assertFalse(actual)

    def test_pretty_print_xml_object_simple(self):
        test_input = """<?xml version="1.0" encoding="UTF-8"?>
        <shiporder orderid="889923"
        xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
        xsi:noNamespaceSchemaLocation="test.xsd"><orderperson>John Smith</orderperson><shipto><name>Ola Nordmann</name><address>Langgt 23</address><city>4000 Stavanger</city><country>Norway</country></shipto><item><title>Empire Burlesque</title><note>Special Edition</note><quantity>1</quantity><price>10.90</price></item><item><title>Hide your heart</title><quantity>1</quantity><price>9.90</price></item></shiporder>
        """
        actual = pretty_print_xml_object(get_xml_object_from_raw_input(test_input))
        expected = """<shiporder xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" orderid="889923" xsi:noNamespaceSchemaLocation="test.xsd">\n  <orderperson>John Smith</orderperson>\n  <shipto>\n    <name>Ola Nordmann</name>\n    <address>Langgt 23</address>\n    <city>4000 Stavanger</city>\n    <country>Norway</country>\n  </shipto>\n  <item>\n    <title>Empire Burlesque</title>\n    <note>Special Edition</note>\n    <quantity>1</quantity>\n    <price>10.90</price>\n  </item>\n  <item>\n    <title>Hide your heart</title>\n    <quantity>1</quantity>\n    <price>9.90</price>\n  </item>\n</shiporder>\n"""
        self.assertEquals(actual, expected)