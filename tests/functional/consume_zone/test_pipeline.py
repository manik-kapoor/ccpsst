import os
import unittest
from datetime import datetime

from pyspark.sql.types import *
from pyspark.sql import functions as F

from app.common.constants.constants import HIVE_APPEND, LQ_DATASET_NAME
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.common.utils.utils_spark import is_dataframe_non_empty
from app.common.data_access.utils_hive import get_table_partitions, create_empty_hive_table_with_partition, \
    create_empty_hive_table
from app.constants.tables.lq_defaultfund_contribution import LqDefaultFundContributionTable as D_TBL
from app.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageMessage, MilStageStatus, \
    MilStageName
from app.common.data_access.utils_hive import read_dataframe_from_hive_table, write_dataframe_to_hive_table
from app.consume_zone import liquidity_tables_list, credit_tables_list
from app.consume_zone.pipeline import read_refined_tables
from cicd.utilities.hive import create_database, drop_database
from tests import session, hws, sc

from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

rz_database = "test_refined_zone"
cz_database = "test_consume_zone"
ref_database = "test_reference"
mil_table_name = "master_ingestion_log"
defaultfund_table = "ti_lq_defaultfundcontribution_1"
my_path = os.path.abspath(os.path.dirname(__file__))


class TestConsumeZonePipeline(EtlFrameworkSparkTestCase):
    """
    Test case for the data ingestion pipeline of the XML submission data from Refined zone to Consume Zone.
    """

    def test_pipeline(self):
        expected_data = [
            ('F0000000000000000000', 'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1', '1234',
             '213800DNG4MAWN176L80', 'CCPSSTL00013', 1)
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
        expected = session.createDataFrame(expected_data, schema)

        send = False  # Disabling send mail process from Workbench as it might raise security concerns.

        mil_df = get_master_ingestion_log(hws, ref_database, mil_table_name,
                                          'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1',
                                          MilStageName.CONSUME, MilStageName.REFINED, '', '', send)


        dfs = read_refined_tables(hws, rz_database, cz_database,
                                  'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1',
                                  [defaultfund_table])

        for df, table in dfs:
            partitions = get_table_partitions(hws, cz_database, table)
            self.assertEqual(len(partitions), 3)
            write_dataframe_to_hive_table(df, cz_database, table, HIVE_APPEND, partitions=partitions)

        self.assertDataFrameEqual(expected, df)

        dfs = read_refined_tables(hws, cz_database, rz_database,
                                  'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1',
                                  [defaultfund_table])

        for df_cz, table in dfs:
            pass

        self.assertDataFrameEqual(expected, df_cz)

        mil_df = update_mil(mil_df, MilStageName.CONSUME, MilStageMessage.HDFS_SUCCESS, MilStageStatus.SUCCESS)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hws, ref_database, mil_table_name))

        df_ref = read_dataframe_from_hive_table(hws, ref_database, mil_table_name)
        df_col = df_ref.collect()
        df_ref = df_ref.filter(
            (F.col(mil.DATA_FILE_NAME) == 'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1') & (
                    F.col(mil.STAGE_STATUS) == MilStageStatus.SUCCESS) & (
                    F.col(mil.STAGE_NAME) == MilStageName.CONSUME)
        )
        self.assertEqual(len(df_col), 2)
        self.assertEqual(is_dataframe_non_empty(df_ref), True)

    def setUp(self):
        hws.executeUpdate("set hive.exec.dynamic.partition = true")
        hws.executeUpdate("set hive.exec.dynamic.partition.mode = nonstrict")
        hws.executeUpdate("set hive.tez.container.size = 1024")

        create_database(hws, rz_database)
        create_database(hws, cz_database)
        create_database(hws, ref_database)

        columns, partitions = [], []
        columns.append((D_TBL.CLEARING_MEMBER_LEI, "STRING"))
        columns.append((D_TBL.FILE_NAME, "STRING"))
        columns.append((D_TBL.UNIQUE_ID, "STRING"))
        partitions.append((D_TBL.CCP_LEI, "STRING"))
        partitions.append((D_TBL.REFERENCE, "STRING"))
        partitions.append((D_TBL.VERSION, "INT"))

        create_empty_hive_table_with_partition(hws,
                                               database=rz_database,
                                               table=defaultfund_table,
                                               columns=columns,
                                               partitions=partitions)

        create_empty_hive_table_with_partition(hws,
                                               database=cz_database,
                                               table=defaultfund_table,
                                               columns=columns,
                                               partitions=partitions)

        columns_mil = []
        columns_mil.append((mil.INGESTION_ID, "STRING"))
        columns_mil.append((mil.STAGE_NAME, "STRING"))
        columns_mil.append((mil.STAGE_MESSAGE, "STRING"))
        columns_mil.append((mil.STAGE_TIMESTAMP, "TIMESTAMP"))
        columns_mil.append((mil.STAGE_STATUS, "STRING"))
        columns_mil.append((mil.DATA_FILE_NAME, "STRING"))
        columns_mil.append((mil.DATASET_NAME, "STRING"))

        create_empty_hive_table(hws,
                                database=ref_database,
                                table=mil_table_name,
                                columns=columns_mil)

        data_1 = [
            ('F0000000000000000000', 'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1', '1234', '213800DNG4MAWN176L80', 'CCPSSTL00013', 1)
        ]
        data_2 = [
            ('F0000000000000000001', 'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V2', '1234', '213800DNG4MAWN176L80', 'CCPSSTL00013', 2)
        ]

        data_mil = [
            ('F0000000000000000001', MilStageName.REFINED, MilStageMessage.HDFS_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L80_CCPSSTL_2020-10-27T112115_CCPSSTL00013_V1','CCPSSTL')
        ]

        mil_fields = [
            StructField(mil.INGESTION_ID, StringType()),
            StructField(mil.STAGE_NAME, StringType()),
            StructField(mil.STAGE_MESSAGE, StringType()),
            StructField(mil.STAGE_TIMESTAMP, TimestampType()),
            StructField(mil.STAGE_STATUS, StringType()),
            StructField(mil.DATA_FILE_NAME, StringType()),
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

        df1 = session.createDataFrame(data_1, schema)
        df2 = session.createDataFrame(data_2, schema)
        df_mil = session.createDataFrame(data_mil, schema_mil)

        partitions_by = []
        partitions_by.append('ccp_lei')
        partitions_by.append("reference")
        partitions_by.append("version")

        write_dataframe_to_hive_table(df1, rz_database, defaultfund_table, HIVE_APPEND, partitions=partitions_by)
        write_dataframe_to_hive_table(df2, rz_database, defaultfund_table, HIVE_APPEND, partitions=partitions_by)
        write_dataframe_to_hive_table(df_mil, ref_database, mil_table_name, HIVE_APPEND)

    def tearDown(self):
        sc.stop()
        drop_database(hws, rz_database)
        drop_database(hws, cz_database)
        drop_database(hws, ref_database)


if __name__ == '__main__':
    unittest.main()