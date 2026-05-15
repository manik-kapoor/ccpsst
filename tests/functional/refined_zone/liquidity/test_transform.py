import unittest

from datetime import datetime
from decimal import Decimal
from pyspark.sql.types import StructType, StructField, StringType, DateType, DecimalType, BooleanType

from app.refined_zone.etl.liquidity.collateral_received import CollateralReceived
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as cr
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as rh
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from tests.functional.refined_zone.rz_test_data_table_creation import get_currency_codes, get_country_codes, \
    get_fx_rates, get_party_dataframe, get_clearing_members_dataframe
from tests.utils import test_setup


class TestRefinedZoneTransform(EtlFrameworkSparkTestCase):

    @staticmethod
    def add_extra_spark_configs():
        return [('spark.dynamicAllocation.enabled', 'true'),
                ('spark.dynamicAllocation.maxExecutors', '5'),
                ('spark.executors.core', '2')]

    @classmethod
    def setUpClass(cls):
        TestRefinedZoneTransform.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests(),
                                                          config=cls.add_extra_spark_configs())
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
    def tearDownClass(cls):
        cls.sc.stop()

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

    def test_pipeline_transform(self):
        expected_data = [
            # ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
            #  'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
            #  '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
            #  datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
            #  '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
            #  '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('5.31'), True,
            #  Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'),
            #  Decimal('20.00000000000000000000000000')
            #  ),
            ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
             'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
             '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
             '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('3.13'), True,
             Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'),
             Decimal('20.00000000000000000000000000')
             )#,
            # ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
            #  'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
            #  '213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
            #  datetime.strptime('2020-01-01', '%Y-%m-%d'), datetime.strptime('2020-01-01', '%Y-%m-%d'),
            #  '213800UC9Y217JGUQ791', 'GBP', 'IND', Decimal('5.00'), Decimal('10.00'), Decimal('20.00'),
            #  '5555555', 'CMEC', 'CME', 'CME Gr', True, True, Decimal('7.29'), True,
            #  Decimal('5.00000000000000000000000000'), Decimal('10.00000000000000000000000000'),
            #  Decimal('20.00000000000000000000000000')
            #  )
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
        actual = CollateralReceived(self.sparkSession, 'sz_db', 'rz_db', 'test_table').transform(
            self.df,
            self.get_reporting_header_dataframe(self),
            get_party_dataframe(self.sparkSession),
            get_currency_codes(self.sparkSession),
            get_country_codes(self.sparkSession),
            get_clearing_members_dataframe(self.sparkSession),
            get_fx_rates(self.sparkSession))
        self.assertDataFrameEqual(expected, actual)


if __name__ == '__main__':
    unittest.main()
