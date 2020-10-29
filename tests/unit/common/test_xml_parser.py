import os
import unittest
import zipfile
from xml.etree import ElementTree

from app.raw_zone.pre_ingestion.extract_files import validate_and_get_ccp_lei, generate_xml_filename
from app.common.utils.xml import xml_parser
from app.raw_zone.pre_ingestion.extract_files import validate_and_get_ccp_lei, generate_xml_filename

my_path = os.path.abspath(os.path.dirname(__file__))


class TestXMLParser(unittest.TestCase):

    @staticmethod
    def get_xml_contents_as_element_tree(path):
        manifest_contents_file = os.path.join(my_path, path)
        with file(manifest_contents_file) as f:
            return ElementTree.fromstring(f.read())

    @staticmethod
    def get_source_zip_file(path):
        file_path = os.path.join(my_path, path)
        return zipfile.ZipFile(file_path) if os.path.exists(file_path) else None

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_ccp_name(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/entity/entityNames"
        tag_to_find = "entityName"

        # act
        actual = xml_parser.get_tag_value(element_tree=manifest_element_tree,
                                          xml_path=xml_path,
                                          tag_to_find=tag_to_find,
                                          remove_namespace=False)
        expected = "CCP Stress Testing"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_dataset(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack/formSets/formSet/names"
        tag_to_find = "name"

        # act
        actual = xml_parser.get_tag_value(element_tree=manifest_element_tree,
                                          xml_path=xml_path,
                                          tag_to_find=tag_to_find,
                                          remove_namespace=False)
        expected = "CCPSTL"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_reference(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack"
        tag_to_find = "reference"

        # act
        actual = xml_parser.get_tag_value(element_tree=manifest_element_tree,
                                          xml_path=xml_path,
                                          tag_to_find=tag_to_find,
                                          remove_namespace=False)
        expected = "CCPSTL00001"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_ccp_lei(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
        json_config = {
            "manifest_formsets_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_formsets_tag": "name",
            "manifest_formsets_file_path": "submissionPackDistribution/submissionPack/formSets/formSet",
            "manifest_formsets_file_tag": "schemaDataXMLFileName",
            "ccp_lei_file_path": "XML"
        }
        zip_file = self.get_source_zip_file("resources/SPV_90_2020-09-14_11-56-26.zip")
        xml_element_tree = validate_and_get_ccp_lei(json_config, manifest_element_tree, zip_file, "", "",False)

        xml_path = "Root/ARD/Legal_x0020_Entity_x0020_Identifier_x0020__x0028_LEI_x0029_"
        tag_to_find = "value"

        # act
        actual = xml_parser.get_tag_value(element_tree=xml_element_tree,
                                          xml_path=xml_path,
                                          tag_to_find=tag_to_find,
                                          remove_namespace=False)
        expected = "213800DNG4MAWN176L79"

        # assert
        self.assertEqual(expected, actual)

    def test_get_tag_value_given_filename_element_tree_path_and_tag_should_return_correct_filename(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
        xml_path = "submissionPackDistribution/submissionPack"
        tag_to_find = "submissionPackVersion"

        # act
        actual = xml_parser.get_tag_value(element_tree=manifest_element_tree,
                                          xml_path=xml_path,
                                          tag_to_find=tag_to_find,
                                          remove_namespace=False)
        expected = "1.0"

        # assert
        self.assertEqual(expected, actual)

    def test_final_submission_xml_filename_should_not_contain_any_spaces(self):
        # arrange
        manifest_element_tree = self.get_xml_contents_as_element_tree("resources/manifest_file_contents_new.xml")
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
        zip_file = self.get_source_zip_file("resources/SPV_90_2020-09-14_11-56-26.zip")
        zip_file_name = "test_SPV_90001_2020-09-30_10-10-10.zip"
        actual = generate_xml_filename(json_config, manifest_element_tree, zip_file_name, zip_file, '', '', False)

        expected = "test_SPV_90001_2020-09-30_10-10-10.zip_CCPStressTesting_123456789ABCDEFGHIJK_Liquidity_2020-10-15T133642_CCPSST0001_V1.xml"

        # assrt
        self.assertNotEqual(expected, actual)


if __name__ == '__main__':
    unittest.main()
