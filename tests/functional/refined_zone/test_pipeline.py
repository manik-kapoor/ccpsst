import unittest

from datetime import datetime
from decimal import Decimal
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, DecimalType, BooleanType

from app.refined_zone.pipeline import _load_reference_tables

from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestRefinedZonePipelineFunc(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestRefinedZonePipelineFunc.initialize_spark_session()
        # data = [
        #     ('213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
        #      datetime.strptime('2020-01-01', '%Y-%m-%d'),
        #      datetime.strptime('2020-01-01', '%Y-%m-%d'),
        #      '213800UC9Y217JGUQ791',
        #      'GBP',
        #      'IND',
        #      Decimal('5.0'),
        #      Decimal('10.0'),
        #      Decimal('20.0'),
        #      '5555555'
        #      )
        # ]
        #
        # fields = [
        #     StructField(cr.CCP_LEI, StringType()),
        #     StructField('data_file_name', StringType()),
        #     StructField(rh.REPORTING_PERIOD_START, DateType()),
        #     StructField(rh.REPORTING_PERIOD_END, DateType()),
        #     StructField(cr.COLLATERAL_CUSTODIAN_LEI, StringType()),
        #     StructField(cr.COLLATERAL_ISO_CURRENCY, StringType()),
        #     StructField(cr.COLLATERAL_COUNTRY_ISO_CODE, StringType()),
        #     StructField(cr.COLLATERAL_MARKET_VALUE, DecimalType()),
        #     StructField(cr.COLLATERAL_COVER_VALUE, DecimalType()),
        #     StructField(cr.COLLATERAL_STRESSED_SCENARIO_VALUE, DecimalType()),
        #     StructField(cr.ACCOUNT_ID, StringType())
        #
        # ]
        #
        # schema = StructType(fields)
        # cls.df = cls.sparkSession.createDataFrame(data, schema)

    def test_load_reference_tables(self):
        # todo - fill in this test
        # todo - scrap fx rates param?
        actual = _load_reference_tables(hive_context=self.hive_warehouse_session, database=1, tables=2,
                                        reporting_period_start_date=3, fx_rates=4)