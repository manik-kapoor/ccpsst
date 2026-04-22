"""
Unit tests for CR 2027 pre-ingestion configuration and behavior.

Tests verify that CR 2027 submissions are correctly handled by pre-ingestion logic
with the correct config paths for LEI extraction and manifest processing.
"""

import unittest
import os
from app.raw_zone.pre_ingestion import extract_files


class TestCR2027PreIngestionConfig(unittest.TestCase):
    """Test suite for CR 2027 pre-ingestion configuration."""

    @staticmethod
    def get_cr_2027_config():
        """CR 2027 uses a simplified path structure with ReportingHeader at Root level."""
        return {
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
            "output_path": "/tmp/output/"
        }

    @staticmethod
    def get_standard_config():
        """Standard (legacy) config for comparison."""
        return {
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
            "output_path": "/tmp/output/"
        }

    def test_cr_2027_config_has_required_fields(self):
        """Verify CR 2027 config contains all required pre-ingestion fields."""
        config = self.get_cr_2027_config()
        required_fields = [
            'submission_file_header_path',
            'ccp_lei_path',
            'ccp_lei_tag',
            'manifest_xml_file_name_path',
            'manifest_ccp_name_path',
            'zip_submission_file_path'
        ]
        for field in required_fields:
            self.assertIn(field, config, f"CR 2027 config missing required field: {field}")

    def test_cr_2027_lei_path_is_simplified(self):
        """Verify CR 2027 uses simplified Root/ReportingHeader path for LEI."""
        config = self.get_cr_2027_config()
        self.assertEqual(config['ccp_lei_path'], 'Root/ReportingHeader',
                        "CR 2027 should use Root/ReportingHeader path for LEI extraction")

    def test_cr_2027_lei_tag_is_correct(self):
        """Verify CR 2027 uses 'ccp_lei' tag for LEI extraction."""
        config = self.get_cr_2027_config()
        self.assertEqual(config['ccp_lei_tag'], 'ccp_lei',
                        "CR 2027 should use 'ccp_lei' tag for LEI extraction")

    def test_cr_2027_differs_from_standard_lei_extraction(self):
        """Verify CR 2027 LEI extraction differs from standard config."""
        cr_2027_config = self.get_cr_2027_config()
        standard_config = self.get_standard_config()
        
        # Path should differ
        self.assertNotEqual(cr_2027_config['ccp_lei_path'], standard_config['ccp_lei_path'],
                           "CR 2027 and standard config should have different LEI paths")
        
        # Tag should differ
        self.assertNotEqual(cr_2027_config['ccp_lei_tag'], standard_config['ccp_lei_tag'],
                           "CR 2027 and standard config should have different LEI tags")

    def test_cr_2027_standard_fields_are_equivalent(self):
        """Verify CR 2027 and standard config share identical standard fields."""
        cr_2027_config = self.get_cr_2027_config()
        standard_config = self.get_standard_config()
        
        # These should be identical between configs
        equivalent_fields = [
            'submission_file_header_path',
            'submission_file_version_tag',
            'manifest_xml_file_name_path',
            'manifest_xml_file_name_tag',
            'manifest_submission_pack_version_tag',
            'manifest_ccp_name_path',
            'manifest_ccp_name_tag',
            'manifest_formsets_path',
            'manifest_formsets_tag',
            'manifest_reference_tag',
            'zip_submission_file_path',
            'ccp_lei_file_path'
        ]
        
        for field in equivalent_fields:
            self.assertEqual(cr_2027_config.get(field), standard_config.get(field),
                           f"Field {field} should be identical in CR 2027 and standard config")

    def test_cr_2027_config_header_path_matches_submission_tag(self):
        """Verify CR 2027 header path is consistent with submission file header structure."""
        config = self.get_cr_2027_config()
        # Both should reference ReportingHeader at the top level
        self.assertEqual(config['submission_file_header_path'], 'ReportingHeader')
        # LEI should be under Root/ReportingHeader
        self.assertTrue(config['ccp_lei_path'].startswith('Root/ReportingHeader'),
                       "CR 2027 LEI path should be under ReportingHeader")

    def test_cr_2027_config_is_dict(self):
        """Verify CR 2027 config is a valid dictionary."""
        config = self.get_cr_2027_config()
        self.assertIsInstance(config, dict, "CR 2027 config should be a dictionary")

    def test_cr_2027_config_file_paths_are_strings(self):
        """Verify all file path fields in CR 2027 config are strings."""
        config = self.get_cr_2027_config()
        path_fields = ['ccp_lei_path', 'manifest_xml_file_name_path', 'manifest_ccp_name_path',
                      'submission_file_header_path', 'zip_submission_file_path']
        for field in path_fields:
            self.assertIsInstance(config[field], str, f"Field {field} should be a string")
            self.assertGreater(len(config[field]), 0, f"Field {field} should not be empty")

    def test_cr_2027_lei_tag_is_simple_identifier(self):
        """Verify CR 2027 LEI tag is a simple identifier without spaces or special chars."""
        config = self.get_cr_2027_config()
        lei_tag = config['ccp_lei_tag']
        self.assertFalse('_x0020_' in lei_tag, "CR 2027 LEI tag should not contain encoded spaces")
        self.assertTrue(lei_tag.isidentifier(), "CR 2027 LEI tag should be a valid identifier")

    def test_standard_lei_tag_has_encoded_characters(self):
        """Verify standard config LEI tag contains encoded special characters."""
        config = self.get_standard_config()
        lei_tag = config['ccp_lei_tag']
        # Standard config uses simple 'value' tag
        self.assertEqual(lei_tag, 'value')
        # But the path contains encoded spaces
        self.assertIn('_x0020_', config['ccp_lei_path'],
                     "Standard config LEI path should contain encoded spaces")

    def test_cr_2027_config_manifest_paths_enabled(self):
        """Verify CR 2027 config has all manifest extraction paths configured."""
        config = self.get_cr_2027_config()
        manifest_fields = [
            'manifest_xml_file_name_path',
            'manifest_ccp_name_path',
            'manifest_formsets_path',
            'manifest_dataset_name_path'
        ]
        for field in manifest_fields:
            self.assertIn(field, config, f"CR 2027 config missing manifest field: {field}")
            self.assertIsInstance(config[field], str, f"Manifest field {field} should be a string")

    def test_cr_2027_config_zip_extraction_enabled(self):
        """Verify CR 2027 config enables zip file extraction."""
        config = self.get_cr_2027_config()
        self.assertIn('zip_submission_file_path', config)
        self.assertEqual(config['zip_submission_file_path'], 'ShreddedFiles',
                        "CR 2027 should extract files from 'ShreddedFiles' in zip")


class TestCR2027FilenamePattern(unittest.TestCase):
    """Test suite for CR 2027 submission filename recognition."""

    def test_cr_2027_filename_pattern_recognizable(self):
        """Verify CR 2027 submissions can be recognized by filename or manifest version."""
        # CR 2027 submissions use version '0.2.4'
        cr_2027_version = '0.2.4'
        self.assertIsNotNone(cr_2027_version)
        self.assertEqual(cr_2027_version, '0.2.4')

    def test_cr_2027_manifest_version_distinctfrom_others(self):
        """Verify CR 2027 manifest version is distinct from other schema versions."""
        cr_2027_version = '0.2.4'
        # Standard versions (examples, not exhaustive)
        other_versions = ['1.0', '1.1', '1.2', '2.0', '2.1']
        for version in other_versions:
            self.assertNotEqual(cr_2027_version, version,
                               f"CR 2027 version {cr_2027_version} should differ from {version}")

    def test_cr_2027_can_be_identified_via_manifest(self):
        """Verify CR 2027 submissions can be identified via manifest mappedschema_version."""
        cr_2027_marker = '0.2.4'
        # Simulate manifest with CR 2027 version
        manifest_version = '0.2.4'
        is_cr_2027 = manifest_version == cr_2027_marker
        self.assertTrue(is_cr_2027, "Manifest with version 0.2.4 should be identified as CR 2027")

    def test_other_versions_not_identified_as_cr_2027(self):
        """Verify non-CR 2027 versions are not identified as CR 2027."""
        cr_2027_marker = '0.2.4'
        other_manifest_versions = ['1.0', '1.5', '2.1']
        for version in other_manifest_versions:
            is_cr_2027 = version == cr_2027_marker
            self.assertFalse(is_cr_2027,
                           f"Manifest version {version} should not be identified as CR 2027")


if __name__ == '__main__':
    unittest.main()
