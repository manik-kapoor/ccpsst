import os
import shutil
import unittest

from app.raw_zone.pre_ingestion import extract_files
from etl_framework.common.utils.xml_utilities.general_functions import get_xml_object_from_raw_input
from etl_framework.common.utils.utils_zip import get_contents_from_file_inside_zip, get_source_zip_file

path = os.path.abspath(os.path.dirname(__file__))
config_path = os.path.join(path, 'resources/config.json')
zip_path = os.path.join(path, 'resources/test.zip')
tmp_path = os.path.join(path, 'resources/tmp')


class TestPreIngetion(unittest.TestCase):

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
            "ccp_lei_tag": "value"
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
        file_name, ccp_name, dataset_name = extract_files._extract_xml_file(zip_file=zip_file, output_path=tmp_path, json_config=config,
                                                    manifest_xml_object=manifest, zip_file_name='test', sender='',
                                                    recipient='', send=False, env='dev')
        file_path = os.path.join(path, 'resources/tmp/' + file_name)
        self.assertTrue(os.path.exists(file_path))

    def test_pre_ingestion_process_manifest(self):
        zip_file = self.get_zip_file(zip_path)
        manifest = self.get_manifest_file(zip_file)

        config = self.get_config()
        extract_files._extract_manifest_file(output_path=tmp_path, zip_file=zip_file, manifest_xml_object=manifest,
                                             json_config=config, xml_file_name='test_xml')
        file_path = os.path.join(path, 'resources/tmp/manifest.manifest')
        print(file_path)
        self.assertTrue(os.path.exists(file_path))

    def setUp(self):
        if not os.path.exists(tmp_path):
            os.mkdir(tmp_path)

    def tearDown(self):
        if os.path.exists(tmp_path):
            shutil.rmtree(tmp_path)


if __name__ == '__main__':
    unittest.main()
