import unittest

from app.common.constants.constants import CR_2027_SCHEMA_VERSION, EMAIL_CR_DATASET_NAME, EMAIL_LQ_DATASET_NAME
from app.raw_zone import xsd_liquidity_path, xsd_credit_path, xsd_cr_2027_path
from app.raw_zone.worker import is_cr_2027_submission, should_route_to_cr_2027
from app.structured_zone import lq_xml_config_path, cr_xml_config_path, cr_2027_xml_config_path


class TestWorkerRouting(unittest.TestCase):
    """Unit tests for worker.py routing helpers. All tested functions are pure (no HDFS/MIL)."""

    # ------------------------------------------------------------------
    # is_cr_2027_submission
    # ------------------------------------------------------------------

    def test_cr_2027_version_returns_true(self):
        self.assertTrue(is_cr_2027_submission({'mappedschema_version': '0.2.4'}))

    def test_cr_standard_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': '1.3'}))

    def test_lq_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': '1.2'}))

    def test_empty_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': ''}))

    def test_missing_version_key_returns_false(self):
        self.assertFalse(is_cr_2027_submission({}))

    def test_none_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': None}))

    def test_whitespace_padded_version_returns_true(self):
        self.assertTrue(is_cr_2027_submission({'mappedschema_version': '  0.2.4  '}))

    def test_wrong_patch_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': '0.2.3'}))

    def test_wrong_minor_version_returns_false(self):
        self.assertFalse(is_cr_2027_submission({'mappedschema_version': '0.3.4'}))

    # ------------------------------------------------------------------
    # should_route_to_cr_2027
    # ------------------------------------------------------------------

    def test_cr_2027_credit_submission_routes_true(self):
        manifest_values = {'mappedschema_version': '0.2.4'}
        ccp_from_filename_dict = {'DATASET_NAME': 'CCPSTC'}
        self.assertTrue(should_route_to_cr_2027(manifest_values, ccp_from_filename_dict))

    def test_cr_2027_liquidity_submission_routes_false(self):
        manifest_values = {'mappedschema_version': '0.2.4'}
        ccp_from_filename_dict = {'DATASET_NAME': 'CCPSTL'}
        self.assertFalse(should_route_to_cr_2027(manifest_values, ccp_from_filename_dict))

    def test_non_2027_credit_submission_routes_true(self):
        manifest_values = {'mappedschema_version': '1.3'}
        ccp_from_filename_dict = {'DATASET_NAME': 'CCPSTC'}
        self.assertTrue(should_route_to_cr_2027(manifest_values, ccp_from_filename_dict))

    # ------------------------------------------------------------------
    # Path constants — confirm the correct paths are wired for each route
    # ------------------------------------------------------------------

    def test_cr_2027_xsd_path_is_distinct_from_credit(self):
        self.assertNotEqual(xsd_cr_2027_path, xsd_credit_path)

    def test_cr_2027_xsd_path_is_distinct_from_liquidity(self):
        self.assertNotEqual(xsd_cr_2027_path, xsd_liquidity_path)

    def test_cr_2027_config_path_is_distinct_from_cr(self):
        self.assertNotEqual(cr_2027_xml_config_path, cr_xml_config_path)

    def test_cr_2027_config_path_is_distinct_from_lq(self):
        self.assertNotEqual(cr_2027_xml_config_path, lq_xml_config_path)

    def test_cr_2027_xsd_path_contains_cr_2027(self):
        self.assertIn('cr_2027', xsd_cr_2027_path)

    def test_cr_2027_config_path_contains_cr_2027(self):
        self.assertIn('cr_2027', cr_2027_xml_config_path)

    def test_schema_version_constant_value(self):
        """Single constant means a future version change is one edit."""
        self.assertEqual(CR_2027_SCHEMA_VERSION, '0.2.4')

    def test_cr_2027_email_dataset_name_matches_credit(self):
        """CR 2027 shares the CREDIT email dataset name."""
        self.assertEqual(EMAIL_CR_DATASET_NAME, 'CREDIT')
        self.assertEqual(EMAIL_LQ_DATASET_NAME, 'LIQUIDITY')


if __name__ == '__main__':
    unittest.main()
