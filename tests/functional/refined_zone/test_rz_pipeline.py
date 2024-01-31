import unittest

from datetime import datetime
from pyspark.sql import tests as T

from app.refined_zone.pipeline import run_refined
from app.constants.tables.lq_defaultfund_contribution import LqDefaultFundContributionTable as TBL
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageMessage, \
    MilStageStatus, MilStageName
from etl_framework.common.data_access.utils_hive import create_empty_hive_table_with_partition, \
    create_empty_hive_table, write_dataframe_to_hive_table, get_table_name
from etl_framework.common.constants.constants import HIVE_APPEND
from cicd.utilities.hive import create_database, drop_database

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from tests.functional.refined_zone import refined_test_data as RTD

sz_database = "test_cppsst_structured_zone"
rz_database = "test_ccpsst_refined_zone"
ref_database = "test_rz_refdata"
mil_table_name = "master_ingestion_log"
lq_table = "ti_lq_defaultfundcontribution_1"
curr_table = "curr_rz_test"
country_table = "country_rz_test"
fx_table = "fx_rz_test"
party_table = "party_rz_test"


class TestRefinedZonePipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        TestRefinedZonePipeline.initialize_spark_session()
        # create databases
        create_database(cls.hive_warehouse_session, sz_database)
        create_database(cls.hive_warehouse_session, rz_database)
        create_database(cls.hive_warehouse_session, ref_database)

        # create tables
        RTD.create_currency_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                                  table=curr_table)
        RTD.create_country_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                                 table=country_table)
        RTD.create_fx_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                            table=fx_table)
        RTD.create_party_table(hws=cls.hive_warehouse_session, sparkSession=cls.sparkSession, database=ref_database,
                               table=party_table)

        sz_columns, partitions = [], []
        sz_columns.append((TBL.CLEARING_MEMBER_LEI, "STRING"))
        sz_columns.append((TBL.ISO_CURRENCY, "STRING"))
        sz_columns.append((TBL.DEFAULTFUND, "STRING"))
        sz_columns.append((TBL.DEFAULTFUND_CONTRIBUTION_VALUE, "DECIMAL(38,2)"))
        sz_columns.append((TBL.UNIQUE_ID, "STRING"))
        sz_columns.append((TBL.REPORTING_PERIOD_START, "STRING"))
        sz_columns.append((TBL.REPORTING_PERIOD_END, "STRING"))        
        partitions.append((TBL.CCP_LEI, "STRING"))
        partitions.append((TBL.REFERENCE, "STRING"))
        partitions.append((TBL.VERSION, "INT"))

        create_empty_hive_table_with_partition(cls.hive_warehouse_session, database=sz_database, table=lq_table,
                                               columns=sz_columns, partitions=partitions)

        # create_empty_hive_table_with_partition(self.hive_warehouse_session,
        #                                        database=rz_database,
        #                                        table=cr_table,
        #                                        columns=columns,
        #                                        partitions=partitions)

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
        Test
        """
        zip_file_name = 'SPV_263674_2020-09-09_17-23-22.zip'
        input_file_name = 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-09-09T112115_CCPSTL00013_V1'

        # setup dataframes
        sz_data = [
            ('F0000000000000000000', 'USD', 'LME', 42606121.14, '12345', '2020-09-09', '2020-09-09',
             '213800DNG4MAWN176L80', 'CCPSTL00013', 1)
        ]

        mil_data = [
            ('ING1', MilStageName.STRUCTURED, MilStageMessage.HIVE_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-09-09T112115_CCPSTL00013_V1', 'CCP-SST',
             'CCPSTL'),
            ('ING1', MilStageName.REFINED, '', datetime.now(), '',
             'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-09-09T112115_CCPSTL00013_V1', 'CCP-SST', 'CCPSTL')
        ]

        sz_fields = [
            T.StructField(TBL.CLEARING_MEMBER_LEI, T.StringType()),
            T.StructField(TBL.ISO_CURRENCY, T.StringType()),
            T.StructField(TBL.DEFAULTFUND, T.StringType()),
            T.StructField(TBL.DEFAULTFUND_CONTRIBUTION_VALUE, T.FloatType()),
            T.StructField(TBL.UNIQUE_ID, T.StringType()),
            T.StructField(TBL.REPORTING_PERIOD_START, T.StringType()),
            T.StructField(TBL.REPORTING_PERIOD_END, T.StringType()),
            T.StructField(TBL.CCP_LEI, T.StringType()),
            T.StructField(TBL.REFERENCE, T.StringType()),
            T.StructField(TBL.VERSION, T.IntegerType())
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

        sz_schema = T.StructType(sz_fields)
        mil_schema = T.StructType(mil_fields)

        sz_df = self.sparkSession.createDataFrame(data=sz_data, schema=sz_schema)
        mil_df = self.sparkSession.createDataFrame(data=mil_data, schema=mil_schema)

        partitions_by = ['ccp_lei', "reference", "version"]

        write_dataframe_to_hive_table(df=sz_df, database_name=sz_database, table_name=lq_table, write_mode=HIVE_APPEND,
                                      partitions=partitions_by)
        write_dataframe_to_hive_table(df=mil_df, database_name=ref_database, table_name=mil_table_name,
                                      write_mode=HIVE_APPEND)

        run_refined(hc=self.hive_warehouse_session, sz_database=sz_database, rz_database=rz_database,
                    mosr_database=ref_database, ref_database=ref_database, mil_table_name=mil_table_name,
                    party=party_table, country=country_table, currency=curr_table, fx_rates=fx_table,
                    input_file_name=input_file_name, sender_email='', recipient_email='', ccp_database=rz_database,
                    ccp_table=lq_table, send=False, environment='dev', zip_file_name=zip_file_name)
        

        # actual_df = self.hive_warehouse_session.table(get_table_name(sz_database, lq_table))
        # actual_df1 = self.hive_warehouse_session.table(get_table_name(ref_database, mil_table_name))
        # actual_df.show()
        # actual_df1.show()
        # act3 = self.hive_warehouse_session.table(get_table_name(ref_database, curr_table))
        # act3.show()