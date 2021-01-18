import unittest
from datetime import datetime

from pyspark.sql.types import StructType, StructField, StringType, DateType

from app.refined_zone.enrichment import ccp
from tests import session
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestEDMCountryCodes(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        cls.data = [
            ('LMEC', '123', 'PRIM'),
            ('LMEC', '123', 'HIGR'),
            ('LMEC', '123', 'UMGR'),
            ('LMEC', '123', 'NIGS'),
            ('LMEC', '123', 'HISP'),
            ('LMEC', '123', 'SURI'),
            ('LMEC', '123', 'EXSP'),
            ('LMEC', '123', 'DFIM'),
            ('LMEC', '123', 'INDF'),
            ('LMEC', '224', 'PRIM'),
            ('LMEC', '224', 'PRIM'),
            ('LMEC', '224', 'LMGR'),
            ('LMEC', '224', 'NIGS'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'INDF'),
            ('LMEC', '500', 'INDF'),
            ('LMEC', '600', 'NIGS'),
            ('LMEC', '600', 'SURI'),
            ('LMEC', '600', 'SURI')
        ]

        cls.fields = [
            StructField('CCP', StringType()),
            StructField('LEI', StringType()),
            StructField('credit_quality', StringType())
        ]

        cls.schema = StructType(cls.fields)

        cls.country_codes_df = session.createDataFrame(cls.data, cls.schema)

    def test_filter_ccp_dataframe(self):
        ccp_data = [
            ('LMEC', '123', 'INDF', datetime.strptime('2020-12-01', '%Y-%m-%d')),
            ('LMEC', '300', 'INDF', datetime.strptime('2020-08-01', '%Y-%m-%d')),
            ('LMEC', '600', 'SURI', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('LMEC', '224', 'NIGS', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('LMEC', '600', 'INDF', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField('ccp', StringType()),
            StructField('lei', StringType()),
            StructField('credit_quality', StringType()),
            StructField('reportingdate', DateType())
        ]

        schema = StructType(fields)
        ccp_df = session.createDataFrame(ccp_data, schema)

        expected_ccp_data = [
            ('LMEC', '600', 'SURI', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('LMEC', '224', 'NIGS', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('LMEC', '600', 'INDF', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        expected_df = session.createDataFrame(expected_ccp_data, schema)

        actual_df = ccp.filter_ccp_dataframe(ccp_df, 'LMEC', '2020-01-01')
        self.assertDataFrameEqual(expected_df, actual_df)

    def test_extract_credit_quality(self):
        df = self.country_codes_df
        df = ccp.extract_credit_quality(df, 'credit_quality')

        expected_data = [
            ('LMEC', '123', 'INDF'),
            ('LMEC', '300', 'INDF'),
            ('LMEC', '600', 'SURI'),
            ('LMEC', '224', 'NIGS'),
            ('LMEC', '500', 'INDF')
        ]

        fields = [
            StructField('CCP', StringType()),
            StructField('LEI', StringType()),
            StructField('credit_quality', StringType())
        ]

        expected_schema = StructType(fields)
        expected_df = session.createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(expected_df, df)


if __name__ == '__main__':
    unittest.main()
