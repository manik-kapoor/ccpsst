import os
import os.path
import unittest
import zipfile
from xml.etree import ElementTree

from etl_framework.common.utils.shell_interface import execute_terminal_command
from etl_framework.common.utils.xml_utilities.general_functions import get_tag_value

from app.common.utils.util_functions import remove_file_except_given, list_hdfs_files_absolute_path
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
        xml_element_tree = validate_and_get_ccp_lei(json_config, manifest_element_tree, zip_file, "test.zip", "", "",
                                                    False, "dev")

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
        actual, ccp_name, dataset_name = generate_xml_filename(json_config, manifest_element_tree, zip_file_name,
                                                               zip_file, '', '',
                                                               False, "dev")

        expected = "test_SPV_90001_2020-09-30_10-10-10.zip_CCPStressTesting_123456789ABCDEFGHIJK_CCPSTL_2020-10-15T133642_CCPSST0001_V1.xml"

        # assrt
        self.assertNotEqual(expected, actual)

    def test_remove_file_except_given(self):
        test_folder = "test_utils_hdfs"
        test_file_1 = "test_file_1.txt"
        test_file_2 = "test_file_2.txt"
        test_file_3 = "test_file_3.txt"

        test_file_path_1 = test_folder + "/" + test_file_1
        test_file_path_2 = test_folder + "/" + test_file_2
        test_file_path_3 = test_folder + "/" + test_file_3
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", "-p", test_folder])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-touchz", test_file_path_1])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-touchz", test_file_path_2])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-touchz", test_file_path_3])

        try:
            files = list_hdfs_files_absolute_path(test_folder)

            remove_file_except_given(test_file_path_2)
            result = list_hdfs_files_absolute_path(test_folder)
        finally:
            execute_terminal_command(
                commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])

        self.assertTrue(len(result), 1)
        self.assertTrue(len(files), 3)
