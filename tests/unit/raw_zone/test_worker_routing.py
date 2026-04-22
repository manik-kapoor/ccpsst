import unittest

from app.raw_zone.worker import should_route_to_cr_2027


class TestWorkerRouting(unittest.TestCase):
    """Unit tests for worker.py routing helpers. All tested functions are pure (no HDFS/MIL)."""

    # ------------------------------------------------------------------
    # should_route_to_cr_2027
    # ------------------------------------------------------------------

    def test_cr_2027_credit_submission_routes_true(self):
        ccp_from_filename_dict = {'DATASET_NAME': 'CCPSTC'}
        self.assertTrue(should_route_to_cr_2027(ccp_from_filename_dict))

    def test_cr_2027_liquidity_submission_routes_false(self):
        ccp_from_filename_dict = {'DATASET_NAME': 'CCPSTL'}
        self.assertFalse(should_route_to_cr_2027(ccp_from_filename_dict))

    def test_missing_dataset_routes_false(self):
        self.assertFalse(should_route_to_cr_2027({}))


if __name__ == '__main__':
    unittest.main()
