import uuid
from datetime import datetime
from decimal import Decimal

from etl_framework.common.data_access.utils_hive import drop_database
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, DateType

from app.refined_zone.pipeline import _load_reference_tables, _keep_latest_partition
from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.enrichment.fxrates import FXRates as f
from app.refined_zone.tables.enrichment.party import PartyTable as p
from tests.functional.refined_zone.rz_test_data_table_creation import create_currency_table, create_country_table, \
    create_fx_table, create_party_table, get_currency_codes, get_country_codes, get_fx_rates, get_party_dataframe
from tests.utils.test_setup import create_database

temp_db_guid = uuid.uuid4().hex
ref_database = "test_rz_refdata_%s" % temp_db_guid
curr_table = "curr_rz_test"
country_table = "country_rz_test"
fx_table = "fx_rz_test"
party_table = "party_rz_test"


class TestRefinedZonePipelineFunc(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(self):
        TestRefinedZonePipelineFunc.initialize_spark_session()
        create_database(self.hive_warehouse_session, ref_database)

        create_currency_table(hws=self.hive_warehouse_session, sparkSession=self.sparkSession, database=ref_database,
                              table=curr_table)
        create_country_table(hws=self.hive_warehouse_session, sparkSession=self.sparkSession, database=ref_database,
                             table=country_table)
        create_fx_table(hws=self.hive_warehouse_session, sparkSession=self.sparkSession, database=ref_database,
                        table=fx_table)
        create_party_table(hws=self.hive_warehouse_session, sparkSession=self.sparkSession, database=ref_database,
                           table=party_table)

    @classmethod
    def tearDownClass(self):
        self.sc.stop()
        drop_database(self.hive_warehouse_session, ref_database)

    def test_load_reference_tables(self):
        """
        Test reading of ref data. Do tests where reporting_period_start_date is in the tables and also where it is the
        previous day.
        """
        reference_tables = [party_table, country_table, curr_table, fx_table, ]
        reporting_period_start_date_in_table = '2020-01-01'
        reporting_period_start_date_future = '2020-01-03'

        actual1 = _load_reference_tables(hive_context=self.hive_warehouse_session, database=ref_database,
                                         tables=reference_tables,
                                         reporting_period_start_date=reporting_period_start_date_in_table)

        actual2 = _load_reference_tables(hive_context=self.hive_warehouse_session, database=ref_database,
                                         tables=reference_tables,
                                         reporting_period_start_date=reporting_period_start_date_future)

        ref_columns = [
            [p.FULL_NAME, p.IS_ULTIMATELY_CONSOLIDATED_BY, p.LEI, p.FILE_DATE, p.LEGAL_JURISDICTION],
            [count_codes.FILE_DATE, count_codes.ISO_3_DIGIT_CODE],
            [curr_codes.CURRENCY_CODE, curr_codes.FILE_DATE],
            [f.DATA_PROVIDER, f.BASE_CURRENCY_CODE, f.PRICE_DATE, f.QUOTE_CURRENCY_CODE, f.MID_PRICE]
        ]

        fx_filter = (F.col(f.PRICE_DATE) == reporting_period_start_date_in_table)

        expected = [get_party_dataframe(self.sparkSession).select(ref_columns[0]),
                    get_country_codes(self.sparkSession).select(ref_columns[1]),
                    get_currency_codes(self.sparkSession).select(ref_columns[2]),
                    get_fx_rates(self.sparkSession).select(ref_columns[3]).filter(fx_filter)]

        for a, e in zip(actual1, expected):
            self.assertDataFrameEqual(a, e)

        for a, e in zip(actual2, expected):
            self.assertDataFrameEqual(a, e)

    def test_keep_latest_partition(self):
        """
        Keeps only the latest returned FX partition when multiple dates are present.
        """
        data = [
            ('BOE', 'GBP', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'USD', Decimal('1.20')),
            ('BOE', 'GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'), 'USD', Decimal('1.30')),
            ('BOE', 'GBP', datetime.strptime('2020-01-02', '%Y-%m-%d'), 'EUR', Decimal('1.10')),
            ('BOE', 'GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'), 'EUR', Decimal('1.15'))
        ]
        schema = StructType([
            StructField(f.DATA_PROVIDER, StringType()),
            StructField(f.BASE_CURRENCY_CODE, StringType()),
            StructField(f.PRICE_DATE, DateType()),
            StructField(f.QUOTE_CURRENCY_CODE, StringType()),
            StructField(f.MID_PRICE, DecimalType(38, 2))
        ])

        df = self.sparkSession.createDataFrame(data, schema)

        actual = _keep_latest_partition(df, f.PRICE_DATE)

        expected_data = [
            ('BOE', 'GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'), 'USD', Decimal('1.30')),
            ('BOE', 'GBP', datetime.strptime('2020-01-03', '%Y-%m-%d'), 'EUR', Decimal('1.15'))
        ]
        expected_df = self.sparkSession.createDataFrame(expected_data, schema)

        self.assertDataFrameEqual(actual, expected_df)
