import unittest
import os

from etl_framework.common.utils.util_functions import get_file_contents
from etl_framework.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents

from app.common.constants.constants import CCPSST_2027_SCHEMA_VERSION

my_path = os.path.abspath(os.path.dirname(__file__))


class TestCcpsst2027Detection(unittest.TestCase):
    """Unit tests for CCPSST 2027 manifest-version based detection logic in raw zone."""

    def _is_ccpsst_2027(self, manifest_values):
        """Replicate the CCPSST 2027 detection logic from worker.py."""
        mapped_schema_version = (manifest_values.get('mappedschema_version') or '').strip()
        return mapped_schema_version == CCPSST_2027_SCHEMA_VERSION

    def _get_manifest_values_from_fixture(self, fixture_name):
        fixture_path = os.path.join(my_path, 'resources', fixture_name)
        manifest_file_contents = get_file_contents(fixture_path)
        manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_contents)

        submission_pack = manifest_element_tree.find('submissionPackDistribution/submissionPack')
        mapped_schema = manifest_element_tree.find(
            'submissionPackDistribution/submissionPack/formSets/formSet/mappedSchema')
        xml_file_name = submission_pack.find('XMLFileName').text if submission_pack is not None else ''

        return {
            'mappedschema_version': mapped_schema.get('version') if mapped_schema is not None else '',
            'mappedschema_name': mapped_schema.get('name') if mapped_schema is not None else '',
            'xml_file_name': xml_file_name,
        }

    def test_ccpsst_2027_manifest_version_detected(self):
        manifest_values = {'mappedschema_version': '0.2.4'}
        self.assertTrue(self._is_ccpsst_2027(manifest_values))

    def test_non_ccpsst_manifest_version_not_detected(self):
        manifest_values = {'mappedschema_version': '1.3'}
        self.assertFalse(self._is_ccpsst_2027(manifest_values))

    def test_missing_manifest_version_not_detected(self):
        manifest_values = {}
        self.assertFalse(self._is_ccpsst_2027(manifest_values))

    def test_blank_manifest_version_not_detected(self):
        manifest_values = {'mappedschema_version': ''}
        self.assertFalse(self._is_ccpsst_2027(manifest_values))

    def test_manifest_version_is_trimmed(self):
        manifest_values = {'mappedschema_version': ' 0.2.4 '}
        self.assertTrue(self._is_ccpsst_2027(manifest_values))

    def test_patch_change_easy_single_constant(self):
        self.assertEqual(CCPSST_2027_SCHEMA_VERSION, '0.2.4')

    def test_manifest_fixture_parses_ccpsst_schema_version(self):
        manifest_values = self._get_manifest_values_from_fixture('manifest_ccpsst_2027_minimal.xml')
        self.assertEqual(manifest_values['mappedschema_version'], '0.2.4')
        self.assertEqual(manifest_values['mappedschema_name'], 'CCPSST_2027')

    def test_manifest_fixture_routes_to_ccpsst(self):
        manifest_values = self._get_manifest_values_from_fixture('manifest_ccpsst_2027_minimal.xml')
        self.assertTrue(self._is_ccpsst_2027(manifest_values))

    def test_manifest_fixture_contains_required_xml_filename(self):
        manifest_values = self._get_manifest_values_from_fixture('manifest_ccpsst_2027_minimal.xml')
        self.assertEqual(manifest_values['xml_file_name'], 'LCHL_CCPSTC_20230420.xml')


if __name__ == '__main__':
    unittest.main()
