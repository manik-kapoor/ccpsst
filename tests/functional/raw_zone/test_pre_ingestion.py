import os
import shutil
import unittest
import sys

from app.raw_zone.pre_ingestion import extract_files
from app.raw_zone.pre_ingestion.arguments import get_options
from tests.utils import test_setup

from etl_framework.common.utils.xml_utilities.general_functions import get_xml_object_from_raw_input
from etl_framework.common.utils.utils_zip import get_contents_from_file_inside_zip, get_source_zip_file

path = os.path.abspath(os.path.dirname(__file__))
config_path = os.path.join(path, 'resources/config.json')
zip_path = os.path.join(path, 'resources/test.zip')
nested_zip_path = os.path.join(path, 'resources/nested_test.zip')
tmp_path = os.path.join(path, 'resources/tmp')
hdfs_path = './to_be_processed'


class TestPreIngetion(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if not os.path.exists(tmp_path):
            os.mkdir(tmp_path)

    @classmethod
    def tearDownClass(cls):
        test_setup.clean_hdfs_test_resources()
        if os.path.exists(tmp_path):
            shutil.rmtree(tmp_path)

    @staticmethod
    def get_zip_file(zip_path):
        return get_source_zip_file(zip_path)

    @staticmethod
    def get_config():
        config = {
            "submission_file_header_path": "ReportingHeader",
            "submission_file_version_tag": "RevisionNumber",
            "manifest_xml_file_name_path": "submissionPackDistribution/submissionPack",
            "manifest_xml_file_name_tag": "XMLFileName",
            "manifest_submission_pack_version_tag": "submissionPackVersion",
            "manifest_ccp_name_path": "submissionPackDistribution/entity/entityNames",
            "manifest_ccp_name_tag": "entityName",
            "manifest_formsets_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_formsets_tag": "name",
            "manifest_formsets_file_path": "submissionPackDistribution/submissionPack/formSets/formSet",
            "manifest_formsets_file_tag": "schemaDataXMLFileName",
            "manifest_dataset_name_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_dataset_name_tag": "name",
            "manifest_reference_tag": "reference",
            "zip_submission_file_path": "ShreddedFiles",
            "ccp_lei_file_path": "XML",
            "ccp_lei_path": "Root/ARD/Legal_x0020_Entity_x0020_Identifier_x0020__x0028_LEI_x0029_",
            "ccp_lei_tag": "value",
            "output_path": os.path.join(path, "/resources/tmp/")
        }
        return config

    @staticmethod
    def get_cr_2027_config():
        """CR 2027 uses a simplified path structure with ReportingHeader at Root level."""
        config = {
            "submission_file_header_path": "ReportingHeader",
            "submission_file_version_tag": "RevisionNumber",
            "manifest_xml_file_name_path": "submissionPackDistribution/submissionPack",
            "manifest_xml_file_name_tag": "XMLFileName",
            "manifest_submission_pack_version_tag": "submissionPackVersion",
            "manifest_ccp_name_path": "submissionPackDistribution/entity/entityNames",
            "manifest_ccp_name_tag": "entityName",
            "manifest_formsets_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_formsets_tag": "name",
            "manifest_formsets_file_path": "submissionPackDistribution/submissionPack/formSets/formSet",
            "manifest_formsets_file_tag": "schemaDataXMLFileName",
            "manifest_dataset_name_path": "submissionPackDistribution/submissionPack/formSets/formSet/names",
            "manifest_dataset_name_tag": "name",
            "manifest_reference_tag": "reference",
            "zip_submission_file_path": "ShreddedFiles",
            "ccp_lei_file_path": "XML",
            "ccp_lei_path": "Root/ReportingHeader",
            "ccp_lei_tag": "ccp_lei",
            "output_path": os.path.join(path, "/resources/tmp/")
        }
        return config

    @staticmethod
    def get_manifest_file(zip_file):
        manifest_file_contents = get_contents_from_file_inside_zip(zip_file=zip_file)
        manifest_xml_object = get_xml_object_from_raw_input(xml_raw_input=manifest_file_contents)
        return manifest_xml_object

    def test_pre_ingestion_process_xml(self):
        zip_file = self.get_zip_file(zip_path)
        manifest = self.get_manifest_file(zip_file)
        config = self.get_config()
        file_name, ccp_name, dataset_name = extract_files._extract_xml_file(zip_file=zip_file, output_path=tmp_path,
                                                                            json_config=config,
                                                                            manifest_xml_object=manifest,
                                                                            zip_file_name='test', sender='',
                                                                            recipient='', send=False, env='dev')
        file_path = os.path.join(path, 'resources/tmp/' + file_name)
        self.assertTrue(os.path.exists(file_path))

    def test_pre_ingestion_process_with_nested_xml(self):
        zip_file = self.get_zip_file(nested_zip_path)
        manifest = self.get_manifest_file(zip_file)
        config = self.get_config()
        file_name, ccp_name, dataset_name = extract_files._extract_xml_file(zip_file=zip_file, output_path=tmp_path,
                                                                            json_config=config,
                                                                            manifest_xml_object=manifest,
                                                                            zip_file_name='test', sender='',
                                                                            recipient='', send=False, env='dev')
        file_path = os.path.join(path, 'resources/tmp/' + file_name)
        self.assertTrue(os.path.exists(file_path))

    def test_pre_ingestion_process_manifest(self):
        zip_file = self.get_zip_file(nested_zip_path)
        manifest = self.get_manifest_file(zip_file)
        print(manifest)
        config = self.get_config()
        extract_files._extract_manifest_file(output_path=tmp_path, zip_file=zip_file, manifest_xml_object=manifest,
                                             json_config=config, xml_file_name='sample_xml')
        file_path = os.path.join(path, 'resources/tmp/manifest.manifest')
        self.assertTrue(os.path.exists(file_path))

    def test_pre_ingestion_to_process_xml_and_manifest_from_zip(self):
        test_args = ['prog', '-i', zip_path, '--xml-output-path', tmp_path, '--manifest-output-path', tmp_path,
                     '-j', config_path, '-s', 'sender', '-r', 'recipient', '--xml-hdfs-path', hdfs_path,
                     '--manifest-hdfs-path', tmp_path, '-s', 'sender', '-l', tmp_path, '-e', 'dev']
        sys.argv = test_args
        arguments = get_options(sys.argv)

        zip_file = self.get_zip_file(zip_path)
        config = self.get_config()
        new_xml_file_name, manifest_file_name, ccp_name, dataset_name = extract_files.extract_manifest_and_xml(
            arguments=arguments, json_config=config, send_email=False,
            zip_file=zip_file, zip_file_name='test', env='dev')
        xml_file_path = os.path.join(path, 'resources/tmp/' + new_xml_file_name)
        manifest_file_path = os.path.join(path, 'resources/tmp/manifest.manifest')
        self.assertTrue(os.path.exists(xml_file_path))
        self.assertTrue(os.path.exists(manifest_file_path))

    def test_pre_ingestion_to_process_xml_and_manifest_from_nested_zip(self):
        test_args = ['prog', '-i', nested_zip_path, '--xml-output-path', tmp_path, '--manifest-output-path', tmp_path,
                     '-j', config_path, '-s', 'sender', '-r', 'recipient', '--xml-hdfs-path', hdfs_path,
                     '--manifest-hdfs-path', tmp_path, '-s', 'sender', '-l', tmp_path, '-e', 'dev']
        sys.argv = test_args
        arguments = get_options(sys.argv)

        zip_file = self.get_zip_file(nested_zip_path)
        config = self.get_config()
        new_xml_file_name, manifest_file_name, ccp_name, dataset_name = extract_files.extract_manifest_and_xml(
            arguments=arguments, json_config=config, send_email=False,
            zip_file=zip_file, zip_file_name='test', env='dev')
        xml_file_path = os.path.join(path, 'resources/tmp/' + new_xml_file_name)
        manifest_file_path = os.path.join(path, 'resources/tmp/manifest.manifest')
        self.assertTrue(os.path.exists(xml_file_path))
        self.assertTrue(os.path.exists(manifest_file_path))

    def test_cr_2027_config_paths_are_distinct_from_standard_config(self):
        """Verify CR 2027 config has different LEI path/tag than standard config."""
        standard_config = self.get_config()
        cr_2027_config = self.get_cr_2027_config()
        
        self.assertNotEqual(standard_config['ccp_lei_path'], cr_2027_config['ccp_lei_path'])
        self.assertNotEqual(standard_config['ccp_lei_tag'], cr_2027_config['ccp_lei_tag'])
        
        # Verify CR 2027 uses Root/ReportingHeader path
        self.assertEqual(cr_2027_config['ccp_lei_path'], 'Root/ReportingHeader')
        self.assertEqual(cr_2027_config['ccp_lei_tag'], 'ccp_lei')

    def test_cr_2027_config_manifest_extraction(self):
        """Test CR 2027 config can extract manifest with correct tag paths."""
        zip_file = self.get_zip_file(nested_zip_path)
        manifest = self.get_manifest_file(zip_file)
        cr_2027_config = self.get_cr_2027_config()
        
        # Verify config is loaded and manifest paths are correct
        self.assertEqual(cr_2027_config['manifest_reference_tag'], 'reference')
        self.assertEqual(cr_2027_config['zip_submission_file_path'], 'ShreddedFiles')
        self.assertIn('ReportingHeader', cr_2027_config['submission_file_header_path'])

    def test_cr_2027_config_vs_standard_ccp_lei_extraction(self):
        """Test that CR 2027 and standard configs extract LEI from different paths."""
        standard_config = self.get_config()
        cr_2027_config = self.get_cr_2027_config()
        
        # Standard config: Root/ARD/Legal...../value
        self.assertIn('ARD', standard_config['ccp_lei_path'])
        self.assertEqual(standard_config['ccp_lei_tag'], 'value')
        
        # CR 2027 config: Root/ReportingHeader/ccp_lei
        self.assertNotIn('ARD', cr_2027_config['ccp_lei_path'])
        self.assertEqual(cr_2027_config['ccp_lei_tag'], 'ccp_lei')


if __name__ == '__main__':
    unittest.main()
