import unittest

from datetime import datetime
from decimal import Decimal
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, DecimalType, BooleanType

from app.refined_zone.etl.liquidity.collateral_received import CollateralReceived
from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.enrichment.fxrates import FXRates as FX_TBL
from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as cr
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as rh
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestRefinedZoneTransform(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestRefinedZoneTransform.initialize_spark_session()
        data = [
            ('213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800UC9Y217JGUQ791',
             'GBP',
             'IND',
             Decimal('5.0'),
             Decimal('10.0'),
             Decimal('20.0'),
             '5555555'
             )
        ]

        fields = [
            StructField(cr.CCP_LEI, StringType()),
            StructField('data_file_name', StringType()),
            StructField(rh.REPORTING_PERIOD_START, DateType()),
            StructField(rh.REPORTING_PERIOD_END, DateType()),
            StructField(cr.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(cr.COLLATERAL_ISO_CURRENCY, StringType()),
            StructField(cr.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(cr.COLLATERAL_MARKET_VALUE, DecimalType()),
            StructField(cr.COLLATERAL_COVER_VALUE, DecimalType()),
            StructField(cr.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType()),
            StructField(cr.ACCOUNT_ID, StringType())

        ]

        schema = StructType(fields)
        cls.df = cls.sparkSession.createDataFrame(data, schema)

    @classmethod
    def tearDown(self):
        self.sc.stop()

    @staticmethod
    def get_reporting_header_dataframe(cls):
        data = [
            ('213800UC9Y217JGUQ791', 'CMECE', 'CMEC', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-30', '%Y-%m-%d'))
        ]

        fields = [
            StructField(rh.CCP_LEI, StringType()),
            StructField(rh.CCP_NAME, StringType()),
            StructField(rh.EDM_CCP_NAME, StringType()),
            StructField(rh.REPORTING_PERIOD_START, DateType()),
            StructField(rh.REPORTING_PERIOD_END, DateType())
        ]

        schema = StructType(fields)

        return cls.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_party_dataframe(cls):
        data = [
            (300078321, '213800UC9Y217JGUQ791', 'CME', 'file_n', '2020-01-01', 300055783, 'LCZ7XYGSLJUHFXXNXD88'),
            (301022397, 'LCZ7XYGSLJUHFXXNXD88', 'CME Gr', 'file_n', '2020-01-01', None, 'UC'),
            (300055783, '213800LG4U725KXYFF25', 'Nex', 'file_n', '2020-01-01', None, 'UC'),
            (500000000, '512392UC9Y217JGUQ791', 'OWI', 'file_n', '2020-01-01', 122222222, 'UC'),
            (122222222, '90910930819ISIJIJE12', 'IDE', 'file_n', '2020-01-01', None, 'UC'),
            (122222221, '90910930819ISIJIJE11', 'IDE', 'file_n', '2020-01-01', 122222221, 'UC'),
            (122222111, '90910930819ISIJIJE13', 'Nex', 'file_n', '2020-01-01', 122221111, 'UC')
        ]

        fields = [
            StructField(p.EDM_PARTY_IDENTIFIER, IntegerType()),
            StructField(p.LEI, StringType()),
            StructField(p.FULL_NAME, StringType()),
            StructField(p.FILE_NAME, StringType()),
            StructField(p.FILE_DATE, StringType()),
            StructField(p.ULTIMATE_PARENT, IntegerType()),
            StructField(p.IS_ULTIMATELY_CONSOLIDATED_BY, StringType())
        ]

        schema = StructType(fields)

        return cls.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_currency_codes(cls):
        data = [
            ('2020-01-01 18:37:24', 'INR'),
            ('2020-01-01 18:37:24', 'GBP'),
            ('2020-01-01 18:37:24', 'USD')
        ]

        fields = [
            StructField(curr_codes.LOADTIME_TIMESTAMP, StringType()),
            StructField(curr_codes.CURRENCY_CODE, StringType())
        ]

        schema = StructType(fields)

        return cls.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_country_codes(cls):
        data = [
            ('2020-01-01 18:37:24', 'IND')
        ]

        fields = [
            StructField(count_codes.LOADTIME_TIMESTAMP, StringType()),
            StructField(count_codes.ISO_3_DIGIT_CODE, StringType())
        ]

        schema = StructType(fields)

        return cls.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_fx_rates(cls):
        data = [
            ('GBP', 'GBP', 'BOE', Decimal('3.13'), datetime.strptime('2020-11-12', '%Y-%m-%d')),
            ('EUR', 'CAD', 'BLOOMBERG', Decimal('1.03'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'GBP', 'BoE', Decimal('5.31'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'GBP', 'BoE', Decimal('7.29'), datetime.strptime('2019-01-21', '%Y-%m-%d')),
            ('GBP', 'NOK', 'REUTERS', Decimal('4.39'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('GBP', 'NZD', 'BLOOMBERG', Decimal('2.30'), datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(FX_TBL.BASE_CURRENCY_CODE, StringType()),
            StructField(FX_TBL.QUOTE_CURRENCY_CODE, StringType()),
            StructField(FX_TBL.DATA_PROVIDER, StringType()),
            StructField(FX_TBL.MID_PRICE, DecimalType(38, 2)),
            StructField(FX_TBL.PRICE_DATE, DateType())

        ]

        schema = StructType(fields)

        return cls.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_clearing_members_dataframe(cls):
        table_b_data = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                         'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                         '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]

        fields = [
            StructField(tbl_b.DEFAULTFUND, StringType()),
            StructField(tbl_b.CLEARINGSERVICE, StringType()),
            StructField(tbl_b.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(tbl_b.ACCOUNT_TYPE, StringType()),
            StructField(tbl_b.OTHERACCOUNT_TYPE, StringType()),
            StructField(tbl_b.ACCOUNT_ID, StringType()),
            StructField('data_file_name', StringType())
        ]

        schema = StructType(fields)
        df = cls.sparkSession.createDataFrame(table_b_data, schema)
        dfs = {"ti_lq_clearingmembersaccounts_1": [df]}
        return dfs

    def test_pipeline_transform(self):
        expected_data = [
            ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
             'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
             '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
             '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('5.31'), True,
             Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'), Decimal('20.00000000000000000000000000')
             ),
            ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
             'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
             '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
             '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('3.13'), True,
             Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'),
             Decimal('20.00000000000000000000000000')
             ),
            ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
             'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
             '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
             '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('7.29'), True,
             Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'),
             Decimal('20.00000000000000000000000000')
             )
        ]

        schema = StructType([
            StructField(cr.DEFAULTFUND, StringType()),
            StructField(cr.CLEARINGSERVICE, StringType()),
            StructField(cr.CLEARINGMEMBER_LEI, StringType()),
            StructField(cr.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(cr.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(cr.ACCOUNT_TYPE, StringType()),
            StructField(cr.OTHERACCOUNT_TYPE, StringType()),
            StructField(cr.CCP_LEI, StringType()),
            StructField('data_file_name', StringType()),
            StructField(cr.REPORTING_PERIOD_START, DateType()),
            StructField(cr.REPORTING_PERIOD_END, DateType()),
            StructField(cr.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(cr.COLLATERAL_ISO_CURRENCY, StringType()),
            StructField(cr.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(cr.COLLATERAL_MARKET_VALUE, DecimalType()),
            StructField(cr.COLLATERAL_COVER_VALUE, DecimalType()),
            StructField(cr.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType()),
            StructField(cr.ACCOUNT_ID, StringType()),
            StructField(cr.EDM_CCP_NAME, StringType()),
            StructField(cr.EDM_COLLATERAL_CUSTODIAN_FULL_NAME, StringType()),
            StructField(cr.EDM_COLLATERAL_CUSTODIAN_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(cr.COLLATERAL_ISO_CURRENCY_EXISTS_EDM, BooleanType(), False),
            StructField(cr.COLLATERAL_COUNTRY_ISO_CODE_EXISTS_EDM, BooleanType(), False),
            StructField(cr.EDM_FX_MID_RATE, DecimalType(38, 2), True),
            StructField(cr.EDM_FX_MID_RATE_EXISTS, BooleanType(), False),
            StructField(cr.COLLATERAL_MARKET_VALUE_GBP, DecimalType(38, 26), True),
            StructField(cr.COLLATERAL_COVER_VALUE_GBP, DecimalType(38, 26), True),
            StructField(cr.COLLATERAL_STRESSED_SCENARIO_VALUE_GBP, DecimalType(38, 26), True),

        ])

        expected = self.sparkSession.createDataFrame(expected_data, schema)
        actual = CollateralReceived(self.sparkSession, 'sz_db', 'rz_db', 'test_table').transform(self.df,
                                                                                  self.get_reporting_header_dataframe(self),
                                                                                  self.get_party_dataframe(self),
                                                                                  self.get_currency_codes(self),
                                                                                  self.get_country_codes(self),
                                                                                  self.get_clearing_members_dataframe(self),
                                                                                  self.get_fx_rates(self))
        self.assertDataFrameEqual(expected, actual)


if __name__ == '__main__':
    unittest.main()