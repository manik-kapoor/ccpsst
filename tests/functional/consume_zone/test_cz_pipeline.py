import os
import unittest
import uuid
from datetime import datetime

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import (get_table_partitions, create_empty_hive_table_with_partition,
                                                         create_empty_hive_table, read_dataframe_from_hive_table,
                                                         write_dataframe_to_hive_table, drop_database)
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageMessage, \
    MilStageStatus, MilStageName
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StringType, IntegerType, StructType, TimestampType

from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.constants.tables.lq_defaultfund_contribution import LqDefaultFundContributionTable as D_TBL
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable
from app.consume_zone.pipeline import _add_missing_liquidity_metadata, read_refined_tables
from tests.utils import test_setup

temp_db_guid = uuid.uuid4().hex
rz_database = "test_refined_zone_%s" % temp_db_guid
cz_database = "test_consume_zone_%s" % temp_db_guid
ref_database = "test_reference_%s" % temp_db_guid
mil_table_name = "master_ingestion_log"
defaultfund_table = "ti_lq_defaultfundcontribution_1"
my_path = os.path.abspath(os.path.dirname(__file__))


class TestConsumeZonePipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        TestConsumeZonePipeline.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests())

        test_setup.create_database(cls.hive_warehouse_session, rz_database)
        test_setup.create_database(cls.hive_warehouse_session, cz_database)
        test_setup.create_database(cls.hive_warehouse_session, ref_database)

        columns, partitions = [], []
        columns.append((D_TBL.CLEARING_MEMBER_LEI, "STRING"))
        columns.append((D_TBL.FILE_NAME, "STRING"))
        columns.append((D_TBL.UNIQUE_ID, "STRING"))
        partitions.append((D_TBL.CCP_LEI, "STRING"))
        partitions.append((D_TBL.REFERENCE, "STRING"))
        partitions.append((D_TBL.VERSION, "INT"))

        create_empty_hive_table_with_partition(cls.hive_warehouse_session,
                                               database=rz_database,
                                               table=defaultfund_table,
                                               columns=columns,
                                               partitions=partitions)

        create_empty_hive_table_with_partition(cls.hive_warehouse_session,
                                               database=cz_database,
                                               table=defaultfund_table,
                                               columns=columns,
                                               partitions=partitions)

        columns_mil = [(mil.INGESTION_ID, "STRING"), (mil.STAGE_NAME, "STRING"), (mil.STAGE_MESSAGE, "STRING"),
                       (mil.STAGE_TIMESTAMP, "TIMESTAMP"), (mil.STAGE_STATUS, "STRING"), (mil.DATA_FILE_NAME, "STRING"),
                       (mil.PROJECT_NAME, "STRING"), (mil.DATASET_NAME, "STRING")]

        create_empty_hive_table(cls.hive_warehouse_session,
                                database=ref_database,
                                table=mil_table_name,
                                columns=columns_mil)

        data_1 = [
            ('F0000000000000000000', 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1', '1234',
             '213800DNG4MAWN176L80', 'CCPSTL00013', 1)
        ]
        data_2 = [
            ('F0000000000000000001', 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V2', '1234',
             '213800DNG4MAWN176L80', 'CCPSTL00013', 2)
        ]

        data_mil = [
            ('F0000000000000000001', MilStageName.REFINED, MilStageMessage.HDFS_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1', 'CCP-SST',
             'CCPSTL')
        ]

        mil_fields = [
            StructField(mil.INGESTION_ID, StringType()),
            StructField(mil.STAGE_NAME, StringType()),
            StructField(mil.STAGE_MESSAGE, StringType()),
            StructField(mil.STAGE_TIMESTAMP, TimestampType()),
            StructField(mil.STAGE_STATUS, StringType()),
            StructField(mil.DATA_FILE_NAME, StringType()),
            StructField(mil.PROJECT_NAME, StringType()),
            StructField(mil.DATASET_NAME, StringType())
        ]

        fields = [
            StructField(D_TBL.CLEARING_MEMBER_LEI, StringType()),
            StructField(D_TBL.FILE_NAME, StringType()),
            StructField(D_TBL.UNIQUE_ID, StringType()),
            StructField(D_TBL.CCP_LEI, StringType()),
            StructField(D_TBL.REFERENCE, StringType()),
            StructField(D_TBL.VERSION, IntegerType())
        ]

        schema = StructType(fields)
        schema_mil = StructType(mil_fields)

        df1 = cls.sparkSession.createDataFrame(data_1, schema)
        df2 = cls.sparkSession.createDataFrame(data_2, schema)
        df_mil = cls.sparkSession.createDataFrame(data_mil, schema_mil)

        partitions_by = ['ccp_lei', "reference", "version"]

        write_dataframe_to_hive_table(df1, rz_database, defaultfund_table, HIVE_APPEND, partitions=partitions_by)
        write_dataframe_to_hive_table(df2, rz_database, defaultfund_table, HIVE_APPEND, partitions=partitions_by)
        write_dataframe_to_hive_table(df_mil, ref_database, mil_table_name, HIVE_APPEND)

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()
        drop_database(cls.hive_warehouse_session, rz_database)
        drop_database(cls.hive_warehouse_session, cz_database)
        drop_database(cls.hive_warehouse_session, ref_database)

    def test_pipeline(self):
        """
        Test case for the data ingestion pipeline of the XML submission data from Refined zone to Consume Zone.
        """
        expected_data = [
            ('F0000000000000000000', 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1', '1234',
             '213800DNG4MAWN176L80', 'CCPSTL00013', 1)
        ]

        fields = [
            StructField(D_TBL.CLEARING_MEMBER_LEI, StringType()),
            StructField(D_TBL.FILE_NAME, StringType()),
            StructField(D_TBL.UNIQUE_ID, StringType()),
            StructField(D_TBL.CCP_LEI, StringType()),
            StructField(D_TBL.REFERENCE, StringType()),
            StructField(D_TBL.VERSION, IntegerType())
        ]

        schema = StructType(fields)
        expected = self.sparkSession.createDataFrame(expected_data, schema)

        send = False  # Disabling send mail process from Workbench as it might raise security concerns.

        mil_df = get_master_ingestion_log(self.hive_warehouse_session, ref_database, mil_table_name,
                                          'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1',
                                          MilStageName.CONSUME, MilStageName.REFINED, '', '', send, 'file.zip', 'dev')

        ccp_from_filename_dict = extract_ccp_identity_from_filename(
            'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1')

        dfs = read_refined_tables(self.hive_warehouse_session, rz_database, cz_database,
                                  [defaultfund_table], ccp_from_filename_dict)

        for df, table in dfs:
            partitions = get_table_partitions(self.hive_warehouse_session, cz_database, table)
            self.assertEqual(len(partitions), 3)
            write_dataframe_to_hive_table(df, cz_database, table, HIVE_APPEND, partitions=partitions)

        self.assertDataFrameEqual(expected, df)

        dfs = read_refined_tables(self.hive_warehouse_session, cz_database, rz_database,
                                  [defaultfund_table], ccp_from_filename_dict)

        for df_cz, table in dfs:
            pass

        self.assertDataFrameEqual(expected, df_cz)

        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HDFS_SUCCESS, MilStageStatus.SUCCESS)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(self.hive_warehouse_session, ref_database,
                                                                      mil_table_name))

        df_ref = read_dataframe_from_hive_table(self.hive_warehouse_session, ref_database, mil_table_name)
        df_col = df_ref.collect()
        df_ref = df_ref.filter(
            (F.col(mil.DATA_FILE_NAME) == 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1') & (
                    F.col(mil.STAGE_STATUS) == MilStageStatus.SUCCESS) & (
                    F.col(mil.STAGE_NAME) == MilStageName.CONSUME)
        )
        self.assertEqual(len(df_col), 2)
        self.assertEqual(is_dataframe_non_empty(df_ref), True)

    def test_add_missing_liquidity_metadata_backfills_load_time_from_reporting_header(self):
        submission_fields = [
            StructField('payment_name', StringType()),
            StructField('unique_id', StringType())
        ]
        reporting_header_fields = [
            StructField(LqReportingHeaderTable.LOAD_TIME, TimestampType())
        ]

        submission_df = self.sparkSession.createDataFrame([
            ('daily margin call', 'abc123')
        ], StructType(submission_fields))
        reporting_header_df = self.sparkSession.createDataFrame([
            (datetime(2026, 5, 7, 11, 51, 46),)
        ], StructType(reporting_header_fields))

        actual = _add_missing_liquidity_metadata(
            submission_df,
            'ti_lq_operationalrequirements_1',
            reporting_header_df
        )

        self.assertIn('load_time', actual.columns)
        self.assertEqual(actual.select('load_time').first()['load_time'], datetime(2026, 5, 7, 11, 51, 46))


if __name__ == '__main__':
    unittest.main()
