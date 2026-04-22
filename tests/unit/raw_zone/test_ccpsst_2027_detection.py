import unittest

from app.common.constants.constants import CCPSST_2027_SCHEMA_VERSION


class TestCcpsst2027Detection(unittest.TestCase):
    """Unit tests for CCPSST 2027 manifest-version based detection logic in raw zone."""

    def _is_ccpsst_2027(self, manifest_values):
        """Replicate the CCPSST 2027 detection logic from worker.py."""
        mapped_schema_version = (manifest_values.get('mappedschema_version') or '').strip()
        return mapped_schema_version == CCPSST_2027_SCHEMA_VERSION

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


if __name__ == '__main__':
    unittest.main()
