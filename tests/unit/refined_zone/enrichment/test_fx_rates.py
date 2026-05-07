from datetime import datetime
from decimal import Decimal

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, DateType, BooleanType

from app.refined_zone.enrichment.fx_rates import join_submission_table_with_fxrates
from app.refined_zone.tables.enrichment.fxrates import FXRates as FX_TBL
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as TBL_B
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as TBL_C


class TestFXRates(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestFXRates.initialize_spark_session()
        cls.data = [
            ('GBP', 'GBP', 'BoE', Decimal('3.13'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('EUR', 'CAD', 'BLOOMBERG', Decimal('1.03'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'EUR', 'BoE', Decimal('5.31'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'HKD', 'BoE', Decimal('7.29'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'NOK', 'REUTERS', Decimal('4.39'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'NZD', 'BLOOMBERG', Decimal('2.30'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'CNY', 'BOE', Decimal('2.30'), datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        cls.fields = [
            StructField(FX_TBL.BASE_CURRENCY_CODE, StringType()),
            StructField(FX_TBL.QUOTE_CURRENCY_CODE, StringType()),
            StructField(FX_TBL.DATA_PROVIDER, StringType()),
            StructField(FX_TBL.MID_PRICE, DecimalType(38, 2)),
            StructField(FX_TBL.PRICE_DATE, DateType())

        ]

        cls.schema = StructType(cls.fields)

        cls.fx_rates_df = cls.sparkSession.createDataFrame(cls.data, cls.schema)

    def test_join_clearing_members_accounts_with_fxrates(self):
        data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.12')),
            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('1.92')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12')),
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.10')),
            ('CNH', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.15'))
        ]

        fields = [
            StructField(TBL_B.INITIALMARGIN_ISO_CURRENCY, StringType()),
            StructField(TBL_B.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT, DecimalType(38, 2))
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.10'), Decimal('3.13'), True,
             Decimal('4.100000')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12'), Decimal('5.31'), True,
             Decimal('0.587571')),
            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('1.92'), None, False, None),
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.12'), None, False, None),
            ('CNH', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.15'), Decimal('2.30'), True,
             Decimal('1.804348'))
        ]

        actual = join_submission_table_with_fxrates(df, self.fx_rates_df, TBL_B.INITIALMARGIN_ISO_CURRENCY,
                                                    TBL_B.EDM_FX_MID_RATE,
                                                    TBL_B.EDM_FX_MID_RATE_EXISTS,
                                                    [TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT],
                                                    [TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT_GBP])

        fields = [
            StructField(TBL_B.INITIALMARGIN_ISO_CURRENCY, StringType()),
            StructField(TBL_B.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT, DecimalType(38, 2)),
            StructField(TBL_B.EDM_FX_MID_RATE, DecimalType(38, 2)),
            StructField(TBL_B.EDM_FX_MID_RATE_EXISTS, BooleanType(), False),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT_GBP, DecimalType(38, 6))

        ]

        expected_schema = StructType(fields)
        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(expected_df, actual)

    def test_join_collateral_received_with_fxrates(self):
        data = [
            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.12'), Decimal('2.12'), Decimal('3.12')),
            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('1.92'), Decimal('1.93'), Decimal('2.02')),
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12'), Decimal('1.12'), Decimal('2.12')),
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.10'), Decimal('4.12'), Decimal('4.14'))
        ]

        fields = [
            StructField(TBL_C.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(TBL_C.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_C.COLLATERAL_MARKET_VALUE, DecimalType(38, 2)),
            StructField(TBL_C.COLLATERAL_COVER_VALUE, DecimalType(38, 2)),
            StructField(TBL_C.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType(38, 2))

        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_data = [
            ('GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.10'), Decimal('4.12'), Decimal('4.14'),
             Decimal('3.13'), True, Decimal('4.100000'), Decimal('4.120000'), Decimal('4.140000')),

            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12'), Decimal('1.12'), Decimal('2.12'),
             Decimal('5.31'), True, Decimal('0.587571'), Decimal('0.210923'), Decimal('0.399247')),

            ('SGD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('1.92'), Decimal('1.93'), Decimal('2.02'),
             None, False, None, None, None),

            ('INR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.12'), Decimal('2.12'), Decimal('3.12'),
             None, False, None, None, None)
        ]

        fields = [
            StructField(TBL_C.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(TBL_C.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_C.COLLATERAL_MARKET_VALUE, DecimalType(38, 2)),
            StructField(TBL_C.COLLATERAL_COVER_VALUE, DecimalType(38, 2)),
            StructField(TBL_C.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType(38, 2)),
            StructField(TBL_C.EDM_FX_MID_RATE, DecimalType(38, 2)),
            StructField(TBL_C.EDM_FX_MID_RATE_EXISTS, BooleanType(), False),
            StructField(TBL_C.COLLATERAL_MARKET_VALUE_GBP, DecimalType(38, 6)),
            StructField(TBL_C.COLLATERAL_COVER_VALUE_GBP, DecimalType(38, 6)),
            StructField(TBL_C.COLLATERAL_STRESSED_SCENARIO_VALUE_GBP, DecimalType(38, 6))

        ]

        expected_schema = StructType(fields)
        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual Dataframe
        columns_to_calculate = [
            TBL_C.COLLATERAL_MARKET_VALUE,
            TBL_C.COLLATERAL_COVER_VALUE,
            TBL_C.COLLATERAL_STRESSED_SCENARIO_VALUE
        ]

        output_columns = [
            TBL_C.COLLATERAL_MARKET_VALUE_GBP,
            TBL_C.COLLATERAL_COVER_VALUE_GBP,
            TBL_C.COLLATERAL_STRESSED_SCENARIO_VALUE_GBP
        ]

        actual = join_submission_table_with_fxrates(df, self.fx_rates_df, TBL_C.COLLATERAL_COUNTRY_ISO_CODE,
                                                    TBL_C.EDM_FX_MID_RATE, TBL_C.EDM_FX_MID_RATE_EXISTS,
                                                    columns_to_calculate, output_columns)

        self.assertDataFrameEqual(expected_df, actual)

    def test_join_clearing_members_accounts_with_duplicate_fx_history(self):
        data = [
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12')),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.00'))
        ]
        fields = [
            StructField(TBL_B.INITIALMARGIN_ISO_CURRENCY, StringType()),
            StructField(TBL_B.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT, DecimalType(38, 2))
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        fx_history = [
            ('GBP', 'EUR', 'BOE', Decimal('4.00'), datetime.strptime('2019-12-31', '%Y-%m-%d')),
            ('GBP', 'EUR', 'BOE', Decimal('5.31'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'USD', 'BOE', Decimal('1.25'), datetime.strptime('2019-12-30', '%Y-%m-%d')),
            ('GBP', 'USD', 'BOE', Decimal('1.50'), datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]
        fx_history_df = self.sparkSession.createDataFrame(fx_history, self.schema)

        actual = join_submission_table_with_fxrates(df, fx_history_df, TBL_B.INITIALMARGIN_ISO_CURRENCY,
                                                    TBL_B.EDM_FX_MID_RATE,
                                                    TBL_B.EDM_FX_MID_RATE_EXISTS,
                                                    [TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT],
                                                    [TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT_GBP])

        expected_data = [
            ('EUR', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('3.12'), Decimal('5.31'), True,
             Decimal('0.587571')),
            ('USD', datetime.strptime('2020-01-01', '%Y-%m-%d'), Decimal('4.00'), Decimal('1.50'), True,
             Decimal('2.666667'))
        ]
        expected_fields = [
            StructField(TBL_B.INITIALMARGIN_ISO_CURRENCY, StringType()),
            StructField(TBL_B.REPORTING_PERIOD_START, DateType()),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT, DecimalType(38, 2)),
            StructField(TBL_B.EDM_FX_MID_RATE, DecimalType(38, 2)),
            StructField(TBL_B.EDM_FX_MID_RATE_EXISTS, BooleanType(), False),
            StructField(TBL_B.PROFIT_AND_LOSS_SCENARIO_AMOUNT_GBP, DecimalType(38, 6))
        ]
        expected_df = self.sparkSession.createDataFrame(expected_data, StructType(expected_fields))

        self.assertEqual(actual.count(), df.count())
        self.assertDataFrameEqual(expected_df, actual)
