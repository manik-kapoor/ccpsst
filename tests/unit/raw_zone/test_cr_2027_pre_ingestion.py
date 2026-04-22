import unittest
import os
import json


class TestCR2027PreIngestionConfig(unittest.TestCase):
    """Lean tests for CR 2027 pre-ingestion configuration."""

    @classmethod
    def setUpClass(cls):
        config_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__)))),
            'app',
            'raw_zone',
            'pre_ingestion',
            'resources',
            'dev_config_cr_2027.json',
        )
        with open(config_path, 'r') as f:
            cls.config = json.load(f)

    def test_config_has_required_keys(self):
        required_keys = {
            'submission_file_header_path',
            'manifest_xml_file_name_path',
            'manifest_reference_tag',
            'zip_submission_file_path',
            'ccp_lei_path',
            'ccp_lei_tag',
        }
        self.assertTrue(required_keys.issubset(self.config.keys()))

    def test_cr_2027_lei_extraction_path_and_tag(self):
        self.assertEqual(self.config['ccp_lei_path'], 'Root/ReportingHeader')
        self.assertEqual(self.config['ccp_lei_tag'], 'ccp_lei')

    def test_cr_2027_lei_extraction_differs_from_legacy_standard(self):
        self.assertNotEqual(
            self.config['ccp_lei_path'],
            'Root/ARD/Legal_x0020_Entity_x0020_Identifier_x0020__x0028_LEI_x0029_',
        )
        self.assertNotEqual(self.config['ccp_lei_tag'], 'value')

    def test_manifest_and_zip_paths_match_expected(self):
        self.assertEqual(
            self.config['manifest_xml_file_name_path'],
            'submissionPackDistribution/submissionPack',
        )
        self.assertEqual(self.config['zip_submission_file_path'], 'ShreddedFiles')


if __name__ == '__main__':
    unittest.main()
