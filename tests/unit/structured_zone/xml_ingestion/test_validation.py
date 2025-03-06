import unittest
import uuid
from datetime import datetime

from etl_framework.common.data_access.utils_hive import drop_database
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

from app.common.utils.util_functions import extract_ccp_identity_from_filename, get_last_available_date
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as TBL
from app.structured_zone.xml_ingestion.validation import is_lei_missing
from tests.functional.refined_zone.rz_test_data_table_creation import create_party_table
from tests.utils.test_setup import create_database

temp_db_guid = uuid.uuid4().hex
test_db = 'test_unit_ccpsst_validation_%s' % temp_db_guid
party_table = "party_unit_val_test"


class TestStructuredZonePipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(self):
        TestStructuredZonePipeline.initialize_spark_session()
        create_database(self.hive_warehouse_session, test_db)
        create_party_table(hws=self.hive_warehouse_session, sparkSession=self.sparkSession, database=test_db,
                           table=party_table)

    @classmethod
    def tearDownClass(self):
        self.sc.stop()
        drop_database(self.hive_warehouse_session, test_db)

    def test_check_is_lei_missing_should_return_false(self):
        """
        1. test is_lei_missing returns False when LEI does exist for exact reporting date
        2. test is_lei_missing returns False when LEI does exist for party data before reporting date
        """
        rh_df1 = self.sparkSession.createDataFrame(
            [(datetime.strptime('2020-01-01', '%Y-%m-%d'), '213800UC9Y217JGUQ791')],
            [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])
        rh_df2 = self.sparkSession.createDataFrame(
            [(datetime.strptime('2020-01-02', '%Y-%m-%d'), '213800UC9Y217JGUQ791')],
            [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])

        self.assertFalse(is_lei_missing(rh_df1, self.hive_warehouse_session, test_db, party_table))
        self.assertFalse(is_lei_missing(rh_df2, self.hive_warehouse_session, test_db, party_table))

    def test_check_is_lei_missing_should_return_true_for_earlier_date(self):
        """
        is_lei_missing should return True if look for an earlier report date than in the party table
        """
        rh_df = self.sparkSession.createDataFrame(
            [(datetime.strptime('2019-04-01', '%Y-%m-%d'), '213800UC9Y217JGUQ791')],
            [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])

        self.assertTrue(is_lei_missing(rh_df, self.hive_warehouse_session, test_db, party_table))

    def test_last_available_date(self):
        df = self.sparkSession.createDataFrame([('2020-04-01', 'ABC123456'), ('2020-03-29', 'ABC123457'),
                                                ('2020-03-30', 'ABC123458')], [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])
        avail_date = get_last_available_date(df, TBL.REPORTING_PERIOD_START)
        self.assertEqual(avail_date, '2020-04-01')

    def test_extract_ccp_identity_from_filename(self):
        xml_file_name = 'CMECE_213800DNG4MAWN176L79_CCPSTL_2020-09-14T131313_BTL329190_V5.xml'
        expected_value = {
            "CCP_LEI": "213800DNG4MAWN176L79",
            "REFERENCE": "BTL329190",
            'DATASET_NAME': "CCPSTL",
            "VERSION": 5
        }
        actual_value = extract_ccp_identity_from_filename(xml_file_name)
        self.assertEqual(expected_value, actual_value)


if __name__ == '__main__':
    unittest.main()
