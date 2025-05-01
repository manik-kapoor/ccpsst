import uuid
from datetime import datetime
from pyspark.sql import types as T

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageMessage, \
    MilStageStatus, MilStageName
from etl_framework.common.data_access.utils_hive import create_empty_hive_table, write_dataframe_to_hive_table, \
    get_table_name, drop_database
from etl_framework.common.constants.constants import HIVE_APPEND
from tests.utils.test_setup import create_database
from tests.functional.refined_zone import rz_test_data_table_creation as RTD
from tests.functional.refined_zone.rz_table_constants import TestRZTableConstantsLQ as RTC
from app.refined_zone.tables.liquidity.ccp_member_entities import CCPMemberEntitiesRefined as ccpme
from app.refined_zone.pipeline import run_refined
from tests.utils import test_setup


temp_db_guid = uuid.uuid4().hex
database = "test_structured_zone_%s" % temp_db_guid
sz_database = "test_ccpsst_structured_zone_%s" % temp_db_guid
rz_database = "test_ccpsst_refined_zone_%s" % temp_db_guid
ref_database = "test_rz_refdata_%s" % temp_db_guid
mil_table_name = "master_ingestion_log"
lq_table = "ti_lq_ccpmemberentities_1"
curr_table = "curr_rz_test"
country_table = "country_rz_test"
fx_table = "fx_rz_test"
party_table = "party_rz_test"
rep_header_table = "ti_lq_reportingheader_1"


class TestRefinedZonePipeline(EtlFrameworkSparkTestCase):

    @staticmethod
    def add_extra_spark_configs():
        return [('spark.dynamicAllocation.enabled', 'true'),
                ('spark.dynamicAllocation.maxExecutors', '5'),
                ('spark.executors.core', '2')]

    @classmethod
    def setUpClass(cls):
        TestRefinedZonePipeline.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests(),
                                                         config=cls.add_extra_spark_configs())

        # create databases
        create_database(cls.hive_warehouse_session, sz_database)
        create_database(cls.hive_warehouse_session, rz_database)
        create_database(cls.hive_warehouse_session, ref_database)

        # create test tables
        RTD.create_currency_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                                  table=curr_table)
        RTD.create_country_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                                 table=country_table)
        RTD.create_fx_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                            table=fx_table)
        RTD.create_party_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                               table=party_table)
        RTD.create_reporting_header_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession,
                                          database=sz_database, table=rep_header_table)
        RTD.create_rz_reporting_header_table(hws=cls.hive_warehouse_session, database=rz_database, table=rep_header_table)
        RTD.create_lq_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=lq_table)
        RTD.create_rz_lq_table(hws=cls.hive_warehouse_session, database=rz_database, table=lq_table)

        # create other liquidity tables with empty cached dataframes
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_clearingmemberacct)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_collateralreceived)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_reverserepo)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_otherinvestments)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_cashpaymentsrec)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_physicalsettlements)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_liq_facilities)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_defaultfund)
        RTD.create_cached_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=sz_database, table=RTC.lq_operationalreq)

        # MIL table
        columns_mil = [(mil.INGESTION_ID, "STRING"), (mil.STAGE_NAME, "STRING"), (mil.STAGE_MESSAGE, "STRING"),
                       (mil.STAGE_TIMESTAMP, "TIMESTAMP"), (mil.STAGE_STATUS, "STRING"), (mil.DATA_FILE_NAME, "STRING"),
                       (mil.PROJECT_NAME, "STRING"), (mil.DATASET_NAME, "STRING")]

        create_empty_hive_table(cls.hive_warehouse_session, database=ref_database, table=mil_table_name,
                                columns=columns_mil)

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()
        databases = [sz_database, rz_database]
        for db in databases:
            drop_database(cls.hive_warehouse_session, db)
        try:
            drop_database(cls.hive_warehouse_session, ref_database)
        except Exception as e:
            print('{} not deleted. See error: {}'.format(ref_database, e))

    def test_refined_zone_pipeline(self):
        """
        Test refined zone process end to end
        """
        zip_file_name = 'SPV_263674_2020-09-09_17-23-22.zip'
        input_file_name = 'CMECE_213800UC9Y217JGUQ791_CCPSTL_2020-09-09T112115_CCPSTL00013_V1'

        mil_data = [
            ('ING1', MilStageName.STRUCTURED, MilStageMessage.HIVE_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800UC9Y217JGUQ791_CCPSTL_2020-09-09T112115_CCPSTL00013_V1', 'CCP-SST',
             'CCPSTL'),
            ('ING1', MilStageName.REFINED, '', datetime.now(), '',
             'CMECE_213800UC9Y217JGUQ791_CCPSTL_2020-09-09T112115_CCPSTL00013_V1', 'CCP-SST', 'CCPSTL')
        ]

        mil_fields = [
            T.StructField(mil.INGESTION_ID, T.StringType()),
            T.StructField(mil.STAGE_NAME, T.StringType()),
            T.StructField(mil.STAGE_MESSAGE, T.StringType()),
            T.StructField(mil.STAGE_TIMESTAMP, T.TimestampType()),
            T.StructField(mil.STAGE_STATUS, T.StringType()),
            T.StructField(mil.DATA_FILE_NAME, T.StringType()),
            T.StructField(mil.PROJECT_NAME, T.StringType()),
            T.StructField(mil.DATASET_NAME, T.StringType())
        ]

        mil_schema = T.StructType(mil_fields)

        mil_df = self.sparkSession.createDataFrame(data=mil_data, schema=mil_schema)

        write_dataframe_to_hive_table(df=mil_df, database_name=ref_database, table_name=mil_table_name,
                                      write_mode=HIVE_APPEND)

        # creating the expected df
        expected_fields = [
            T.StructField(ccpme.ENTITY_FULL_NAME, T.StringType()),
            T.StructField(ccpme.ENTITY_LEI, T.StringType()),
            T.StructField(ccpme.EDM_ENTITY_FULL_NAME, T.StringType()),
            T.StructField(ccpme.ULTIMATEPARENT_FULL_NAME, T.StringType()),
            T.StructField(ccpme.ULTIMATEPARENT_LEI, T.StringType()),
            T.StructField(ccpme.EDM_ULTIMATEPARENT_FULL_NAME, T.StringType()),
            T.StructField(ccpme.CLEARINGMEMBER_FLAG, T.BooleanType()),
            T.StructField(ccpme.INVESTMENT_AGENT_FLAG, T.BooleanType()),
            T.StructField(ccpme.INVESTMENT_COUNTERPARTY_FLAG, T.BooleanType()),
            T.StructField(ccpme.PAYMENTBANK_FLAG, T.BooleanType()),
            T.StructField(ccpme.CUSTODIAN_FLAG, T.BooleanType()),
            T.StructField(ccpme.COMMITTED_SECURED_LIQUIDITYPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.UNCOMMITTED_SECURED_LIQUIDITYPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.COMMITTED_UNSECURED_LIQUIDITYPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.UNCOMMITTED_UNSECURED_LIQUIDITYPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.COMMITTED_FXPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.UNCOMMITTED_FXPROVIDER_FLAG, T.BooleanType()),
            T.StructField(ccpme.UNIQUE_ID, T.StringType()),
            T.StructField(ccpme.REPORTING_PERIOD_START, T.DateType()),
            T.StructField(ccpme.REPORTING_PERIOD_END, T.DateType()),
            T.StructField(ccpme.EDM_CCP_NAME, T.StringType()),
            T.StructField(ccpme.CCP_LEI, T.StringType()),
            T.StructField(ccpme.REFERENCE, T.StringType()),
            T.StructField(ccpme.VERSION, T.IntegerType())
        ]

        expected_schema = T.StructType(expected_fields)

        expected_data = [
            ('Entity1209081', 'LEI1209081XXXXXXXXXX', None, 'Entity60 Group', 'GATJJGYQL9EN71KI3KXX', None, True, False, 
             False,
             False, False, False, False, False, False, False, False, '123', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-30', '%Y-%m-%d'), 'CME', '213800UC9Y217JGUQ791', 'CCPSTL00013', 1),
            ('Entity1209082', 'LEI1209081XXXXXXXXXX', None, 'Entity60 Group', 'GATJJGYQL9EN71KI3KXX', None, True, False,
             False,
             False, False, False, False, False, False, False, False, '123', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-30', '%Y-%m-%d'), 'CME', '213800UC9Y217JGUQ791', 'CCPSTL00013', 1),
            ('Entity1209083', 'LEI1209081XXXXXXXXXX', None, 'Entity60 Group', 'GATJJGYQL9EN71KI3KXX', None, True, False,
             False,
             False, False, False, False, False, False, False, False, '123', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-30', '%Y-%m-%d'), 'CME', '213800UC9Y217JGUQ791', 'CCPSTL00013', 1)
        ]
        
        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)

        run_refined(hc=self.hive_warehouse_session, sz_database=sz_database, rz_database=rz_database,
                    mosr_database=ref_database, ref_database=ref_database, mil_table_name=mil_table_name,
                    party=party_table, country=country_table, currency=curr_table, fx_rates=fx_table,
                    input_file_name=input_file_name, sender_email='', recipient_email='', ccp_database=rz_database,
                    ccp_table=lq_table, send=False, environment='dev', zip_file_name=zip_file_name)

        actual_df = self.hive_warehouse_session.table(get_table_name(rz_database, lq_table))
        
        # now confirming dataframes are the same
        self.assertDataFrameEqual(actual_df, expected_df)
