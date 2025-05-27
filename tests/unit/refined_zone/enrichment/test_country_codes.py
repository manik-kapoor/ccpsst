import unittest
from datetime import datetime

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql.types import StructType, StructField, StringType, DateType, BooleanType

from app.refined_zone.enrichment import country_codes
from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as tbl_c
from app.refined_zone.tables.liquidity.liquidity_facilities import LiquidityFacilitiesRefined as tbl_h
from app.refined_zone.tables.liquidity.other_investments import OtherInvestmentsRefined as tbl_e
from app.refined_zone.tables.liquidity.reverse_repo_Investments import ReverseRepoInvestmentsRefined as tbl_d


class TestEDMCountryCodes(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestEDMCountryCodes.initialize_spark_session()
        cls.data = [
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'IND'),
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'IRL'),
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'FRA')
        ]

        cls.fields = [
            StructField(count_codes.FILE_DATE, DateType()),
            StructField(count_codes.ISO_3_DIGIT_CODE, StringType())
        ]

        cls.schema = StructType(cls.fields)

        cls.country_codes_df = cls.sparkSession.createDataFrame(cls.data, cls.schema)

    def test_join_collateral_received(self):
        data = [
            ('IND', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('FRA', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_c.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(tbl_c.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('IND', datetime.strptime('2020-01-01', '%Y-%m-%d'), True),
            ('FRA', datetime.strptime('2020-01-01', '%Y-%m-%d'), True),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_c.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
                                      StructField(tbl_c.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_c.COLLATERAL_COUNTRY_ISO_CODE_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = country_codes.join_submission_table(df, self.country_codes_df,
                                                        tbl_c, tbl_c.COLLATERAL_COUNTRY_ISO_CODE,
                                                        tbl_c.COLLATERAL_COUNTRY_ISO_CODE_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_reverse_repo_Investments(self):
        data = [
            ('IND', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_d.COLLATERAL_ISO_COUNTRY_CODE, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('IND', datetime.strptime('2020-01-02', '%Y-%m-%d'), True),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_d.COLLATERAL_ISO_COUNTRY_CODE, StringType()),
                                      StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_d.COLLATERAL_ISO_COUNTRY_CODE_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = country_codes.join_submission_table(df, self.country_codes_df,
                                                        tbl_d, tbl_d.COLLATERAL_ISO_COUNTRY_CODE,
                                                        tbl_d.COLLATERAL_ISO_COUNTRY_CODE_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_other_investments(self):
        data = [
            ('BGR', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_e.INVESTMENT_ISO_COUNTRYCODE, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('BGR', datetime.strptime('2020-01-01', '%Y-%m-%d'), False),
            ('PRT', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_e.INVESTMENT_ISO_COUNTRYCODE, StringType()),
                                      StructField(tbl_e.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_e.EDM_INVESTMENT_ISO_COUNTRYCODE_EXISTS_EDM, BooleanType(),
                                                  False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = country_codes.join_submission_table(df, self.country_codes_df,
                                                        tbl_e, tbl_e.INVESTMENT_ISO_COUNTRYCODE,
                                                        tbl_e.EDM_INVESTMENT_ISO_COUNTRYCODE_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_liquidity_facilities(self):
        data = []

        fields = [
            StructField(tbl_h.COLLATERAL_PROVIDED_ISO_COUNTRYCODE, StringType()),
            StructField(tbl_h.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = []

        expected_schema = StructType([StructField(tbl_h.COLLATERAL_PROVIDED_ISO_COUNTRYCODE, StringType()),
                                      StructField(tbl_h.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_h.COLLATERAL_PROVIDED_ISO_COUNTRYCODE_EXISTS_EDM, BooleanType(),
                                                  False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = country_codes.join_submission_table(df, self.country_codes_df,
                                                        tbl_h, tbl_h.COLLATERAL_PROVIDED_ISO_COUNTRYCODE,
                                                        tbl_h.COLLATERAL_PROVIDED_ISO_COUNTRYCODE_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)


if __name__ == '__main__':
    unittest.main()
