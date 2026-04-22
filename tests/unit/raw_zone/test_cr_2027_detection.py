import unittest
import os

from etl_framework.common.utils.util_functions import get_file_contents
from etl_framework.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents

from app.common.constants.constants import CR_2027_SCHEMA_VERSION

my_path = os.path.abspath(os.path.dirname(__file__))


class TestCr2027Detection(unittest.TestCase):
    """Unit tests for CR 2027 manifest-version based detection logic in raw zone."""

    def _is_cr_2027(self, manifest_values):
        """Replicate the CR 2027 detection logic from worker.py."""
        mapped_schema_version = (manifest_values.get('mappedschema_version') or '').strip()
        return mapped_schema_version == CR_2027_SCHEMA_VERSION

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

    def test_detects_2027_manifest_version(self):
        manifest_values = {'mappedschema_version': '0.2.4'}
        self.assertTrue(self._is_cr_2027(manifest_values))

    def test_rejects_non_2027_manifest_version(self):
        manifest_values = {'mappedschema_version': '1.3'}
        self.assertFalse(self._is_cr_2027(manifest_values))

    def test_trims_manifest_version_before_compare(self):
        manifest_values = {'mappedschema_version': ' 0.2.4 '}
        self.assertTrue(self._is_cr_2027(manifest_values))

    def test_fixture_parses_and_routes_as_2027(self):
        manifest_values = self._get_manifest_values_from_fixture('manifest_cr_2027_minimal.xml')
        self.assertEqual(manifest_values['mappedschema_version'], '0.2.4')
        self.assertTrue(self._is_cr_2027(manifest_values))


if __name__ == '__main__':
    unittest.main()
