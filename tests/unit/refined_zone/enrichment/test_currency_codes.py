import unittest
from datetime import datetime

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql.types import StructType, StructField, StringType, DateType, BooleanType

from app.refined_zone.enrichment import currency_codes
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.liquidity.cash_payments_receipts import CashPaymentsReceiptsRefined as tbl_f
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as tbl_c
from app.refined_zone.tables.liquidity.default_fund_contribution import DefaultFundContributionRefined as tbl_i
from app.refined_zone.tables.liquidity.liquidity_facilities import LiquidityFacilitiesRefined as tbl_h
from app.refined_zone.tables.liquidity.operational_requirements import OperationalRequirementsRefined as tbl_j
from app.refined_zone.tables.liquidity.other_investments import OtherInvestmentsRefined as tbl_e
from app.refined_zone.tables.liquidity.physical_settlements import PhysicalSettlementsRefined as tbl_g
from app.refined_zone.tables.liquidity.reverse_repo_Investments import ReverseRepoInvestmentsRefined as tbl_d


class TestEDMCurrencyCodes(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestEDMCurrencyCodes.initialize_spark_session()
        cls.data = [
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'INR'),
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'GBP'),
            (datetime.strptime('2020-01-01', '%Y-%m-%d'), 'USD')
        ]

        cls.fields = [
            StructField(curr_codes.FILE_DATE, DateType()),
            StructField(curr_codes.CURRENCY_CODE, StringType())
        ]

        cls.schema = StructType(cls.fields)

        cls.currency_codes_df = cls.sparkSession.createDataFrame(cls.data, cls.schema)

    def test_join_clearing_members_accounts(self):
        data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_b.INITIALMARGIN_ISO_CURRENCY, StringType()),
            StructField(tbl_b.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), True),
            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d'), False),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_b.INITIALMARGIN_ISO_CURRENCY, StringType()),
                                      StructField(tbl_b.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_b.INITIALMARGIN_ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_b, tbl_b.INITIALMARGIN_ISO_CURRENCY,
                                                         tbl_b.INITIALMARGIN_ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_collateral_received(self):
        data = [
            ('FJD', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_c.COLLATERAL_ISO_CURRENCY, StringType()),
            StructField(tbl_c.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('FJD', datetime.strptime('2020-01-01', '%Y-%m-%d'), False),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_c.COLLATERAL_ISO_CURRENCY, StringType()),
                                      StructField(tbl_c.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_c.COLLATERAL_ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_c, tbl_c.COLLATERAL_ISO_CURRENCY,
                                                         tbl_c.COLLATERAL_ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_reverse_repo_Investments(self):
        data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields_collateral = [
            StructField(tbl_d.COLLATERAL_ISO_CURRENCY, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        fields = [
            StructField(tbl_d.CASH_ISO_CURRENCY, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        schema_collateral = StructType(fields_collateral)
        schema = StructType(fields)

        df = self.sparkSession.createDataFrame(data, schema)
        df_collateral = self.sparkSession.createDataFrame(data, schema_collateral)

        expected_data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), True),
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), True),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'), True)
        ]

        expected_schema = StructType([StructField(tbl_d.CASH_ISO_CURRENCY, StringType()),
                                      StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_d.CASH_ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_schema_collateral = StructType([StructField(tbl_d.COLLATERAL_ISO_CURRENCY, StringType()),
                                                 StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
                                                 StructField(tbl_d.COLLATERAL_ISO_CURRENCY_EXISTS_EDM, BooleanType(),
                                                             False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        expected_collateral_df = self.sparkSession.createDataFrame(expected_data, expected_schema_collateral)

        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_d, tbl_d.CASH_ISO_CURRENCY,
                                                         tbl_d.CASH_ISO_CURRENCY_EXISTS_EDM)

        actual_collateral_df = currency_codes.join_submission_table(df_collateral, self.currency_codes_df,
                                                                    tbl_d, tbl_d.COLLATERAL_ISO_CURRENCY,
                                                                    tbl_d.COLLATERAL_ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)
        self.assertDataFrameEqual(expected_collateral_df, actual_collateral_df)

    def test_join_other_investments(self):
        data = []

        fields = [
            StructField(tbl_e.INVESTMENT_CASHVALUE_ISO_CURRENCY, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = []

        expected_schema = StructType([StructField(tbl_e.INVESTMENT_CASHVALUE_ISO_CURRENCY, StringType()),
                                      StructField(tbl_e.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_e.INVESTMENT_CASHVALUE_ISO_CURRENCY_EXISTS_EDM, BooleanType(),
                                                  False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_e, tbl_e.INVESTMENT_CASHVALUE_ISO_CURRENCY,
                                                         tbl_e.INVESTMENT_CASHVALUE_ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_cash_payments_receipts(self):
        data = [
            ('INR', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_f.ISO_CURRENCY, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('INR', datetime.strptime('2020-01-02', '%Y-%m-%d'), True),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), False)
        ]

        expected_schema = StructType([StructField(tbl_f.ISO_CURRENCY, StringType()),
                                      StructField(tbl_f.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_f.ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_f, tbl_f.ISO_CURRENCY,
                                                         tbl_f.ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_physical_settlements(self):
        data = [
            ('INR', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('USD', datetime.strptime('2020-01-04', '%Y-%m-%d')),
            ('GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'))
        ]

        fields_instrument = [
            StructField(tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY, StringType()),
            StructField(tbl_g.REPORTING_PERIOD_START, DateType())
        ]

        fields = [
            StructField(tbl_g.CASHLEG_ISO_CURRENCY, StringType()),
            StructField(tbl_g.REPORTING_PERIOD_START, DateType())
        ]

        schema_instrument = StructType(fields_instrument)
        schema = StructType(fields)

        df = self.sparkSession.createDataFrame(data, schema)
        df_instrument = self.sparkSession.createDataFrame(data, schema_instrument)

        expected_data = [
            ('INR', datetime.strptime('2020-01-02', '%Y-%m-%d'), True),
            ('USD', datetime.strptime('2020-01-04', '%Y-%m-%d'), True),
            ('GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'), True)
        ]

        expected_schema = StructType([StructField(tbl_g.CASHLEG_ISO_CURRENCY, StringType()),
                                      StructField(tbl_g.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_g.CASHLEG_ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_schema_instrument = StructType([StructField(tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY, StringType()),
                                                 StructField(tbl_g.REPORTING_PERIOD_START, DateType()),
                                                 StructField(tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY_EXISTS_EDM,
                                                             BooleanType(),
                                                             False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        expected_instrument_df = self.sparkSession.createDataFrame(expected_data, expected_schema_instrument)

        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_g, tbl_g.CASHLEG_ISO_CURRENCY,
                                                         tbl_g.CASHLEG_ISO_CURRENCY_EXISTS_EDM)

        actual_instrument_df = currency_codes.join_submission_table(df_instrument, self.currency_codes_df,
                                                                    tbl_g, tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY,
                                                                    tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)
        self.assertDataFrameEqual(expected_instrument_df, actual_instrument_df)

    def test_join_liquidity_facilities(self):
        data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields_provided = [
            StructField(tbl_h.CASH_ISO_CURRENCY_PROVIDED, StringType()),
            StructField(tbl_h.REPORTING_PERIOD_START, DateType())
        ]

        fields = [
            StructField(tbl_h.ISO_CURRENCY_OBTAINED, StringType()),
            StructField(tbl_h.REPORTING_PERIOD_START, DateType())
        ]

        schema_provided = StructType(fields_provided)
        schema = StructType(fields)

        df = self.sparkSession.createDataFrame(data, schema)
        df_provided = self.sparkSession.createDataFrame(data, schema_provided)

        expected_data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), True)
        ]

        expected_schema = StructType([StructField(tbl_h.ISO_CURRENCY_OBTAINED, StringType()),
                                      StructField(tbl_h.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_h.ISO_CURRENCY_OBTAINED_EXISTS_EDM, BooleanType(), False)])

        expected_schema_provided = StructType([StructField(tbl_h.CASH_ISO_CURRENCY_PROVIDED, StringType()),
                                               StructField(tbl_h.REPORTING_PERIOD_START, DateType()),
                                               StructField(tbl_h.CASH_ISO_CURRENCY_PROVIDED_EXISTS_EDM, BooleanType(),
                                                           False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        expected_provided_df = self.sparkSession.createDataFrame(expected_data, expected_schema_provided)

        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_h, tbl_h.ISO_CURRENCY_OBTAINED,
                                                         tbl_h.ISO_CURRENCY_OBTAINED_EXISTS_EDM)

        actual_provided_df = currency_codes.join_submission_table(df_provided, self.currency_codes_df,
                                                                  tbl_h, tbl_h.CASH_ISO_CURRENCY_PROVIDED,
                                                                  tbl_h.CASH_ISO_CURRENCY_PROVIDED_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)
        self.assertDataFrameEqual(expected_provided_df, actual_provided_df)

    def test_join_default_fund_contribution(self):
        data = []

        fields = [
            StructField(tbl_i.ISO_CURRENCY, StringType()),
            StructField(tbl_i.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = []

        expected_schema = StructType([StructField(tbl_i.ISO_CURRENCY, StringType()),
                                      StructField(tbl_i.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_i.ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_i, tbl_i.ISO_CURRENCY,
                                                         tbl_i.ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_operational_requirements(self):
        data = [
            ('CZK', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_j.ISO_CURRENCY, StringType()),
            StructField(tbl_j.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('CZK', datetime.strptime('2020-01-01', '%Y-%m-%d'), False),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'), True)
        ]

        expected_schema = StructType([StructField(tbl_j.ISO_CURRENCY, StringType()),
                                      StructField(tbl_j.REPORTING_PERIOD_START, DateType()),
                                      StructField(tbl_j.ISO_CURRENCY_EXISTS_EDM, BooleanType(), False)])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = currency_codes.join_submission_table(df, self.currency_codes_df,
                                                         tbl_j, tbl_j.ISO_CURRENCY,
                                                         tbl_j.ISO_CURRENCY_EXISTS_EDM)

        self.assertDataFrameEqual(expected_df, actual_df)


if __name__ == '__main__':
    unittest.main()
