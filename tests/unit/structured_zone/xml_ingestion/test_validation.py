import unittest

from pyspark.sql.types import *
from datetime import datetime

from app.common.utils.util_functions import extract_ccp_identity_from_filename, get_last_available_date
from app.refined_zone.tables.enrichment.party import PartyTable as P_TBL
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as TBL
from app.structured_zone.xml_ingestion.validation import is_lei_missing
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestStructuredZonePipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestStructuredZonePipeline.initialize_spark_session()

    def test_check_if_lei_exists_should_return_false(self):
        rh_df = self.sparkSession.createDataFrame([(datetime.strptime('2020-01-01', '%Y-%m-%d'), 'ABC123456')], [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])

        schema = StructType([
            StructField(P_TBL.FILE_NAME, StringType(), False),
            StructField(P_TBL.LEI, StringType(), False),
            StructField(P_TBL.FILE_DATE, DateType(), False)
        ])

        party = self.sparkSession.createDataFrame([('Party_File.csv', 'ABC123456',datetime.strptime('2020-01-01', '%Y-%m-%d'))], schema)

        self.assertFalse(is_lei_missing(rh_df, party))

    def test_check_if_lei_exists_should_return_true_for_different_date(self):
        rh_df = self.sparkSession.createDataFrame([(datetime.strptime('2020-04-01', '%Y-%m-%d'), 'ABC123456')], [TBL.REPORTING_PERIOD_START, TBL.CCP_LEI])

        schema = StructType([
            StructField(P_TBL.FILE_NAME, StringType(), False),
            StructField(P_TBL.LEI, StringType(), False),
            StructField(P_TBL.FILE_DATE, DateType(), False)
        ])

        party = self.sparkSession.createDataFrame([('Party_File.csv', 'ABC123457', datetime.strptime('2020-03-21', '%Y-%m-%d')),
                                              ('Party_File.csv', 'ABC123456', datetime.strptime('2020-03-25', '%Y-%m-%d'))], schema)

        self.assertFalse(is_lei_missing(rh_df, party))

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
