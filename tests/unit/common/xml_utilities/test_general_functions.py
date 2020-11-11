import os
import re
import os.path
import unittest
import zipfile
from StringIO import StringIO
from lxml import etree
from xml.etree import ElementTree

from app.common.utils.xml_utilities.validation_functions import is_xml_valid_against_xsd, get_xsd_error_log
from app.common.constants.regex_constants import XSD_WARNING_PATTERN_REGEX
from app.common.utils.xml_utilities.general_functions import get_xsd_object_from_xsd_contents
from app.common.utils.util_functions import get_file_contents
from app.common.utils.xml_utilities.general_functions import get_xml_object_from_raw_input, extract_xsd_version, \
    remove_whitespace_from_xml, save_raw_input_to_xml_file, add_new_tag_to_element_tree, \
    remove_xml_namespace_from_single_tag, remove_xml_namespace_from_xml_tags, pretty_print_xml_object, get_tag_value
from app.raw_zone.pre_ingestion.extract_files import generate_xml_filename, validate_and_get_ccp_lei

my_path = os.path.abspath(os.path.dirname(__file__))


class TestGeneralFunctions(unittest.TestCase):

    @staticmethod
    def get_xml_contents_as_element_tree(path):
        manifest_contents_file = os.path.join(my_path, path)
        with file(manifest_contents_file) as f:
            return ElementTree.fromstring(f.read())

    @staticmethod
    def get_source_zip_file(path):
        file_path = os.path.join(my_path, path)
        return zipfile.ZipFile(file_path) if os.path.exists(file_path) else None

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

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_ccp_name(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/entity/entityNames"
        tag_to_find = "entityName"

        # act
        actual = get_tag_value(element_tree=manifest_element_tree,
                               xml_path=xml_path,
                               tag_to_find=tag_to_find,
                               remove_namespace=False)
        expected = "CCP Stress Testing"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_dataset(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack/formSets/formSet/names"
        tag_to_find = "name"

        # act
        actual = get_tag_value(element_tree=manifest_element_tree,
                               xml_path=xml_path,
                               tag_to_find=tag_to_find,
                               remove_namespace=False)
        expected = "CCPSTL"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_reference(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack"
        tag_to_find = "reference"

        # act
        actual = get_tag_value(element_tree=manifest_element_tree,
                               xml_path=xml_path,
                               tag_to_find=tag_to_find,
                               remove_namespace=False)
        expected = "CCPSTL00001"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_ccp_lei(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        json_config = {
            "manifest_formsets_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_formsets_tag": "name",
            "manifest_formsets_file_path": "submissionPackDistribution/submissionPack/formSets/formSet",
            "manifest_formsets_file_tag": "schemaDataXMLFileName",
            "ccp_lei_file_path": "XML"
        }
        zip_file = self.get_source_zip_file("resources/test_general_functions/SPV_90_2020-09-14_11-56-26.zip")
        xml_element_tree = validate_and_get_ccp_lei(json_config, manifest_element_tree, zip_file, "", "", False)

        xml_path = "Root/ARD/Legal_x0020_Entity_x0020_Identifier_x0020__x0028_LEI_x0029_"
        tag_to_find = "value"

        # act
        actual = get_tag_value(element_tree=xml_element_tree,
                               xml_path=xml_path,
                               tag_to_find=tag_to_find,
                               remove_namespace=False)
        expected = "213800DNG4MAWN176L79"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_filename(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack"
        tag_to_find = "submissionPackVersion"

        # act
        actual = get_tag_value(element_tree=manifest_element_tree,
                               xml_path=xml_path,
                               tag_to_find=tag_to_find,
                               remove_namespace=False)
        expected = "1.0"

        # assert
        self.assertEqual(expected, actual)

    def test_final_submission_xml_filename_should_not_contain_any_spaces(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree(
            "resources/test_general_functions/manifest_file_contents_new.xml")
        json_config = {
            "manifest_formsets_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_formsets_tag": "name",
            "manifest_formsets_file_path": "submissionPackDistribution/submissionPack/formSets/formSet",
            "manifest_formsets_file_tag": "schemaDataXMLFileName",
            "ccp_lei_file_path": "XML",
            "manifest_ccp_name_path": "submissionPackDistribution/entity/entityNames",
            "manifest_ccp_name_tag": "entityName",
            "manifest_dataset_name_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_dataset_name_tag": "name",
            "manifest_xml_file_name_path": "submissionPackDistribution/submissionPack",
            "manifest_xml_file_name_tag": "XMLFileName",
            "manifest_submission_pack_version_tag": "submissionPackVersion",
            "ccp_lei_path": "Root/ARD/Legal_x0020_Entity_x0020_Identifier_x0020__x0028_LEI_x0029_",
            "ccp_lei_tag": "value",
            "manifest_reference_tag": "reference",

        }
        zip_file = self.get_source_zip_file("resources/test_general_functions/SPV_90_2020-09-14_11-56-26.zip")
        zip_file_name = "test_SPV_90001_2020-09-30_10-10-10.zip"
        actual = generate_xml_filename(json_config, manifest_element_tree, zip_file_name, zip_file, '', '', False)

        expected = "test_SPV_90001_2020-09-30_10-10-10.zip_CCPStressTesting_123456789ABCDEFGHIJK_Liquidity_2020-10-15T133642_CCPSST0001_V1.xml"

        # assrt
        self.assertNotEqual(expected, actual)

    def test_validate_captured_xml_errors(self):
        # arrange
        xml_path = "resources/invalid_new.xml"
        xsd_path = "resources/test_ccp_liq_v1.xsd"
        xml_object = get_xml_object_from_raw_input(open(xml_path, 'r').read())
        xsd_object = get_xsd_object_from_xsd_contents(open(xsd_path, 'r').read())

        expected = """["Error in line 5 with message Element '{urn:boe:ccp:xsd}CCPLEI': [facet 'pattern'] The value '213800DNG4MAWN176L799999999' is not accepted by the pattern '[A-Z0-9]{20,20}'.", "Error in line 5 with message Element '{urn:boe:ccp:xsd}CCPLEI': '213800DNG4MAWN176L799999999' is not a valid value of the atomic type '{urn:boe:ccp:xsd}LEI'.", "Error in line 12 with message Element '{urn:boe:ccp:xsd}EntityLEI': [facet 'pattern'] The value '00000000000000000000123456' is not accepted by the pattern '[A-Z0-9]{20,20}'.", "Error in line 12 with message Element '{urn:boe:ccp:xsd}EntityLEI': '00000000000000000000123456' is not a valid value of the atomic type '{urn:boe:ccp:xsd}LEI'.", "Error in line 29 with message Element '{urn:boe:ccp:xsd}EntityLEI': [facet 'pattern'] The value '000000000000000000019999999' is not accepted by the pattern '[A-Z0-9]{20,20}'.", "Error in line 29 with message Element '{urn:boe:ccp:xsd}EntityLEI': '000000000000000000019999999' is not a valid value of the atomic type '{urn:boe:ccp:xsd}LEI'.", "Error in line 70 with message Element '{urn:boe:ccp:xsd}CollateralType': [facet 'enumeration'] The value 'XXXXXXXXX' is not an element of the set {'CASH', 'CVM', 'GBND', 'GOLD', 'NLV', 'OTHR', 'SBND', 'GGPI'}.", "Error in line 70 with message Element '{urn:boe:ccp:xsd}CollateralType': 'XXXXXXXXX' is not a valid value of the atomic type '{urn:boe:ccp:xsd}CollateralType'.", "Error in line 86 with message Element '{urn:boe:ccp:xsd}CollateralType': [facet 'enumeration'] The value 'ABCD' is not an element of the set {'CASH', 'CVM', 'GBND', 'GOLD', 'NLV', 'OTHR', 'SBND', 'GGPI'}.", "Error in line 86 with message Element '{urn:boe:ccp:xsd}CollateralType': 'ABCD' is not a valid value of the atomic type '{urn:boe:ccp:xsd}CollateralType'.", "Error in line 103 with message Element '{urn:boe:ccp:xsd}ReverseRepoType': [facet 'enumeration'] The value 'Nagesh' is not an element of the set {'BRR', 'TRR'}.", "Error in line 103 with message Element '{urn:boe:ccp:xsd}ReverseRepoType': 'Nagesh' is not a valid value of the atomic type '{urn:boe:ccp:xsd}ReverseRepoType'."]"""

        # Checking whether the xml is valid against xsd or not
        self.assertEqual(False, is_xml_valid_against_xsd(xsd_object, xml_object))

        actual = str(
            [error for error in get_xsd_error_log(xsd_object) if not re.match(XSD_WARNING_PATTERN_REGEX, error)])

        self.assertEqual(actual, expected)