import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import *

from app.refined_zone.derivatives import clearing_members_accounts as a_clmem
from app.refined_zone.tables.liquidity.cash_payments_receipts import CashPaymentsReceiptsRefined as tbl_f
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as tbl_c
from app.refined_zone.tables.liquidity.physical_settlements import PhysicalSettlementsRefined as tbl_g
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestClearingmembersaccountsDerivation(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(self):
        TestClearingmembersaccountsDerivation.initialize_spark_session()
        self.table_b_data = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                              'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                              '5555555', 'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2')]
        self.new_fields = [
            StructField(tbl_g.DEFAULTFUND, StringType()),
            StructField(tbl_g.CLEARINGSERVICE, StringType()),
            StructField(tbl_g.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_g.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(tbl_g.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(tbl_g.ACCOUNT_TYPE, StringType()),
            StructField(tbl_g.OTHERACCOUNT_TYPE, StringType())]

        self.fields = [
            StructField(tbl_b.DEFAULTFUND, StringType()),
            StructField(tbl_b.CLEARINGSERVICE, StringType()),
            StructField(tbl_b.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(tbl_b.ACCOUNT_TYPE, StringType()),
            StructField(tbl_b.OTHERACCOUNT_TYPE, StringType()),
            StructField(tbl_b.ACCOUNT_ID, StringType()),
            StructField(tbl_b.FILE_NAME, StringType())
        ]

        self.schema = StructType(self.fields)
        self.table_b_df = self.session.createDataFrame(self.table_b_data, self.schema)

    def test_collateralreceived(self):
        data = [(
            '5555555', 'OTHR', 'collateral_type_other', '0', 'AAA', False,
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '0', None, None, 'AAA', 'False', Decimal('0.0'),
            Decimal('0.0'), False, Decimal('0.0'), Decimal('0.0'), Decimal('0.0'), 'CM',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), 2, Decimal('0.0'), Decimal('0.0'),
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 19:53:48', '%Y-%m-%d %H:%M:%S'), '2be55e93331796f4b377ab539fa60921',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), datetime.strptime('1957-08-13', '%Y-%m-%d'),
            'MARSTONS TRADING LIMITED', '0', 'BTL3254981', 2
        )]
        fields = [
            StructField(tbl_c.ACCOUNT_ID, StringType()),
            StructField(tbl_c.COLLATERAL_TYPE, StringType()),
            StructField(tbl_c.COLLATERAL_TYPE_OTHER, StringType()),
            StructField(tbl_c.COLLATERAL_ISIN, StringType()),
            StructField(tbl_c.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
            StructField(tbl_c.COLLATERAL_COUNTRY_ISO_CODE_EXISTS_EDM, BooleanType()),
            StructField(tbl_c.COLLATERAL_MATURITY_DATE, DateType()),
            StructField(tbl_c.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(tbl_c.EDM_COLLATERAL_CUSTODIAN_FULL_NAME, StringType()),
            StructField(tbl_c.EDM_COLLATERAL_CUSTODIAN_ULTIMATEPARENT_FULL_NAME, StringType()),
            StructField(tbl_c.COLLATERAL_ISO_CURRENCY, StringType()),
            StructField(tbl_c.COLLATERAL_ISO_CURRENCY_EXISTS_EDM, StringType()),
            StructField(tbl_c.COLLATERAL_MARKET_VALUE, DecimalType()),
            StructField(tbl_c.COLLATERAL_COVER_VALUE, DecimalType()),
            StructField(tbl_c.EDM_FX_MID_RATE_EXISTS, BooleanType()),
            StructField(tbl_c.EDM_FX_MID_RATE, DecimalType()),
            StructField(tbl_c.COLLATERAL_MARKET_VALUE_GBP, DecimalType()),
            StructField(tbl_c.COLLATERAL_COVER_VALUE_GBP, DecimalType()),
            StructField(tbl_c.COLLATERAL_PERMITTED_USAGE, StringType()),
            StructField(tbl_c.COLLATERAL_FIRST_USABLE_DATE, DateType()),
            StructField(tbl_c.SCENARIO_ID, IntegerType()),
            StructField(tbl_c.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType()),
            StructField(tbl_c.COLLATERAL_STRESSED_SCENARIO_VALUE_GBP, DecimalType()),
            StructField(tbl_c.FILE_NAME, StringType()),
            StructField(tbl_c.LOAD_TIME, DateType()),
            StructField(tbl_c.UNIQUE_ID, StringType()),
            StructField(tbl_c.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_c.REPORTING_PERIOD_END, DateType()),
            StructField(tbl_c.EDM_CCP_NAME, StringType()),
            StructField(tbl_c.CCP_LEI, StringType()),
            StructField(tbl_c.REFERENCE, StringType()),
            StructField(tbl_c.VERSION, IntegerType())

        ]

        schema = StructType(fields)
        table_c_df = self.session.createDataFrame(data, schema)

        expected_data = [(
            'defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
            'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type', '5555555', 'OTHR',
            'collateral_type_other', '0', 'AAA', False,
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '0', None, None, 'AAA', 'False', Decimal('0.0'),
            Decimal('0.0'), False, Decimal('0.0'), Decimal('0.0'), Decimal('0.0'), 'CM',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), 2, Decimal('0.0'), Decimal('0.0'),
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 19:53:48', '%Y-%m-%d %H:%M:%S'), '2be55e93331796f4b377ab539fa60921',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), datetime.strptime('1957-08-13', '%Y-%m-%d'),
            'MARSTONS TRADING LIMITED', '0', 'BTL3254981', 2
        )]

        expected_schema = StructType(self.new_fields + fields)
        expected_df = self.session.createDataFrame(expected_data, expected_schema)

        actual_df = a_clmem.add_columns_from_clearing_members_accounts(self.table_b_df, table_c_df)
        self.assertDataFrameEqual(expected_df, actual_df)

    def test_cashpaymentsreceipts(self):
        data = [(
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '5555555', 'OTHR',
            'Receive Cash', 'AAA', False,
            'true', '0', None, None, 'true', '0', None, None, 2, Decimal('0.0'), None, None, None,
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 19:53:48', '%Y-%m-%d %H:%M:%S'),
            '5c55c47395a33c3ad6d30a540b5fc25c', datetime.strptime('1957-08-13', '%Y-%m-%d'),
            datetime.strptime('1957-08-13', '%Y-%m-%d'), 'CMECE Limited', '0', 'BTL3254981', 2
        )]
        fields = [
            StructField(tbl_f.PAYMENT_RECEIPT_DATE, DateType()),
            StructField(tbl_f.ACCOUNT_ID, StringType()),
            StructField(tbl_f.FLOW_TYPE, StringType()),
            StructField(tbl_f.DIRECTION, StringType()),
            StructField(tbl_f.ISO_CURRENCY, StringType()),
            StructField(tbl_f.ISO_CURRENCY_EXISTS_EDM, BooleanType()),
            StructField(tbl_f.ASSOCIATED_PAYMENTBANK_NA_FLAG, StringType()),
            StructField(tbl_f.ASSOCIATED_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.EDM_ASSOCIATED_PAYMENTBANK_FULL_NAME, StringType()),
            StructField(tbl_f.EDM_ASSOCIATED_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME, StringType()),
            StructField(tbl_f.BACKUP_PAYMENTBANK_NA_FLAG, StringType()),
            StructField(tbl_f.BACKUP_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.EDM_BACKUP_PAYMENTBANK_FULL_NAME, StringType()),
            StructField(tbl_f.EDM_BACKUP_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME, StringType()),
            StructField(tbl_f.SCENARIO_ID, IntegerType()),
            StructField(tbl_f.PAYMENT_RECEIPT_AMOUNT, DecimalType()),
            StructField(tbl_f.EDM_FX_MID_RATE_EXISTS, BooleanType()),
            StructField(tbl_f.EDM_FX_MID_RATE, DecimalType()),
            StructField(tbl_f.PAYMENT_RECEIPT_AMOUNT_GBP, DecimalType()),
            StructField(tbl_f.FILE_NAME, StringType()),
            StructField(tbl_f.LOAD_TIME, TimestampType()),
            StructField(tbl_f.UNIQUE_ID, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_f.REPORTING_PERIOD_END, DateType()),
            StructField(tbl_f.EDM_CCP_NAME, StringType()),
            StructField(tbl_f.CCP_LEI, StringType()),
            StructField(tbl_f.REFERENCE, StringType()),
            StructField(tbl_f.VERSION, IntegerType())

        ]

        schema = StructType(fields)
        table_f_df = self.session.createDataFrame(data, schema)

        expected_data = [(
            'defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
            'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '5555555',
            'OTHR', 'Receive Cash', 'AAA', False,
            'true', '0', None, None, 'true', '0', None, None, 2, Decimal('0.0'), None, None, None,
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 19:53:48', '%Y-%m-%d %H:%M:%S'),
            '5c55c47395a33c3ad6d30a540b5fc25c', datetime.strptime('1957-08-13', '%Y-%m-%d'),
            datetime.strptime('1957-08-13', '%Y-%m-%d'), 'CMECE Limited', '0', 'BTL3254981', 2
        )]

        expected_schema = StructType(self.new_fields + fields)
        expected_df = self.session.createDataFrame(expected_data, expected_schema)

        actual_df = a_clmem.add_columns_from_clearing_members_accounts(self.table_b_df, table_f_df)
        self.assertDataFrameEqual(expected_df, actual_df)

    def test_physicalsettlements(self):
        data = [(
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '5555555',
            '0', 'String', 'AAA', False, 'AAA', False, 'RECEIVE', Decimal('0.0'), None, None, None,
            Decimal('0.0'), None, None, None, 2, Decimal('0.0'), None,
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 15:08:04', '%Y-%m-%d %H:%M:%S'), '596a86325353e9b47df9bbb51dbc46fd',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), datetime.strptime('1957-08-13', '%Y-%m-%d'), 'CMECE Limited',
            '213800DNG4MAWN176L79', 'BTL3254981', 2

        )]

        fields = [
            StructField(tbl_g.SETTLEMENT_DATE, DateType()),
            StructField(tbl_g.ACCOUNT_ID, StringType()),
            StructField(tbl_g.ISIN, StringType()),
            StructField(tbl_g.NON_ISIN_IDENTIFIER, StringType()),
            StructField(tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY, StringType()),
            StructField(tbl_g.INSTRUMENT_MAIN_ISO_CURRENCY_EXISTS_EDM, StringType()),
            StructField(tbl_g.CASHLEG_ISO_CURRENCY, StringType()),
            StructField(tbl_g.CASHLEG_ISO_CURRENCY_EXISTS_EDM, BooleanType()),
            StructField(tbl_g.DIRECTION_OF_SETTLEMENT_REQUIREMENT, StringType()),
            StructField(tbl_g.CASH_AMOUNT, DecimalType()),
            StructField(tbl_g.EDM_FX_MID_RATE_CASHLEG_EXISTS, BooleanType()),
            StructField(tbl_g.EDM_FX_MID_RATE_CASHLEG, DecimalType()),
            StructField(tbl_g.CASH_AMOUNT_GBP, DecimalType()),
            StructField(tbl_g.MARKET_VALUE_OF_NONCASHLEG, DecimalType()),
            StructField(tbl_g.EDM_FX_MID_RATE_INSTRUMENT_MAIN_EXISTS, BooleanType()),
            StructField(tbl_g.EDM_FX_MID_RATE_INSTRUMENT_MAIN, DecimalType()),
            StructField(tbl_g.MARKET_VALUE_OF_NONCASHLEG_GBP, DecimalType()),
            StructField(tbl_g.SCENARIO_ID, IntegerType()),
            StructField(tbl_g.VALUE_OF_NONCASHLEG_UNDER_SCENARIO, DecimalType()),
            StructField(tbl_g.VALUE_OF_NONCASHLEG_UNDER_SCENARIO_GBP, DecimalType()),
            StructField(tbl_g.FILE_NAME, StringType()),
            StructField(tbl_g.LOAD_TIME, TimestampType()),
            StructField(tbl_g.UNIQUE_ID, StringType()),
            StructField(tbl_g.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_g.REPORTING_PERIOD_END, DateType()),
            StructField(tbl_g.EDM_CCP_NAME, StringType()),
            StructField(tbl_g.CCP_LEI, StringType()),
            StructField(tbl_g.REFERENCE, StringType()),
            StructField(tbl_g.VERSION, IntegerType())

        ]

        schema = StructType(fields)
        table_f_df = self.session.createDataFrame(data, schema)

        expected_data = [(
            'defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
            'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), '5555555',
            '0', 'String', 'AAA', False, 'AAA', False, 'RECEIVE', Decimal('0.0'), None, None, None,
            Decimal('0.0'), None, None, None, 2, Decimal('0.0'), None,
            'CMECE_CCPSTL_2020-08-21T195301_BTL3254981_V2',
            datetime.strptime('2020-08-21 15:08:04', '%Y-%m-%d %H:%M:%S'), '596a86325353e9b47df9bbb51dbc46fd',
            datetime.strptime('1957-08-13', '%Y-%m-%d'), datetime.strptime('1957-08-13', '%Y-%m-%d'), 'CMECE Limited',
            '213800DNG4MAWN176L79', 'BTL3254981', 2
        )]

        expected_schema = StructType(self.new_fields + fields)
        expected_df = self.session.createDataFrame(expected_data, expected_schema)

        actual_df = a_clmem.add_columns_from_clearing_members_accounts(self.table_b_df, table_f_df)
        self.assertDataFrameEqual(expected_df, actual_df)


if __name__ == '__main__':
    unittest.main()
