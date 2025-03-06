import os
import unittest
import uuid

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import write_dataframe_to_hive_table, read_dataframe_from_hive_table, \
    drop_database
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageStatus, \
    MilStageName, MasterIngestionLogTable
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty, is_dataframe_empty
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from app.common.constants.constants import READY_TO_REPLICATE, PROJECT_NAME
from app.common.utils.util_functions import extract_ccp_identity_from_filename

temp_db_guid = uuid.uuid4().hex
ref_database = "test_reference_db_%s" % temp_db_guid
mil_table_name = "master_ingestion_log"
my_path = os.path.abspath(os.path.dirname(__file__))


class TestDataReplicationUtils(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        TestDataReplicationUtils.initialize_spark_session()

        cls.data = [
            ('CCPSTL264751', MilStageName.CONSUME, MilStageStatus.SUCCESS,
             'ICEU_5R6J7JCQRIPQR1EEP713_CCPSTL_2021-05-14T164515_CCPSTL264751_V4',
             PROJECT_NAME, 'CCPSTL', '2021-05-11')
        ]

        cls.fields = [
            StructField(mil.REFERENCE, StringType()),
            StructField(mil.STAGE_NAME, StringType()),
            StructField(mil.STAGE_STATUS, StringType()),
            StructField(mil.DATA_FILE_NAME, StringType()),
            StructField(mil.PROJECT_NAME, StringType()),
            StructField(mil.DATASET_NAME, StringType()),
            StructField(mil.LOAD_DATE, StringType())
        ]

        cls.schema = StructType(cls.fields)
        cls.mil_df = cls.sparkSession.createDataFrame(cls.data, cls.schema)
        cls.hive_warehouse_session.createDatabase(ref_database, True)
        cls.hive_warehouse_session.setDatabase(ref_database)
        cls.hive_warehouse_session.executeUpdate("drop table if exists " + mil_table_name)
        sql = """
                CREATE TABLE IF NOT EXISTS %s.%s
                (
                    %s STRING,
                    %s STRING,
                    %s STRING,
                    %s STRING) PARTITIONED BY (
                    %s STRING,
                    %s STRING,
                    %s STRING                                          
                )
                stored as orc
                """ % (
            ref_database, mil_table_name, mil.REFERENCE, mil.STAGE_NAME, mil.STAGE_STATUS, mil.DATA_FILE_NAME,
            mil.PROJECT_NAME, mil.DATASET_NAME,
            mil.LOAD_DATE)

        cls.hive_warehouse_session.executeUpdate(sql)

        write_dataframe_to_hive_table(cls.mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=[mil.PROJECT_NAME, mil.DATASET_NAME, mil.LOAD_DATE])

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()
        drop_database(cls.hive_warehouse_session, ref_database)

    def test_mil_entry(self):
        """
        Test cases for the Master Ingestion Log update with new entry and to check stage entry in MIL table
        """

        files = '/boe-data/dev/data/raw/ccpsst/xml/ICEU/CCPSTL/SPV_263145_2021-05-11_13-37-25_ICEU_5R6J7JCQRIPQR1EEP713_CCPSTL_2021-05-14T164515_CCPSTL264751_V4.xml_ready_to_replicate'
        file_ready_to_replicate = files.split('/')[-1]
        file_name = file_ready_to_replicate.replace(READY_TO_REPLICATE, '')
        ccp_from_filename_dict = extract_ccp_identity_from_filename(file_name)
        ccp_lei = ccp_from_filename_dict['CCP_LEI']
        dataset_name = ccp_from_filename_dict['DATASET_NAME']
        reference = ccp_from_filename_dict['REFERENCE']
        version = ccp_from_filename_dict['VERSION']
        df_stages = read_dataframe_from_hive_table(self.hive_warehouse_session, ref_database, mil_table_name).filter(
            (F.col(MasterIngestionLogTable.DATASET_NAME) == dataset_name) &
            (F.col(MasterIngestionLogTable.REFERENCE) == reference) &
            (F.col(MasterIngestionLogTable.PROJECT_NAME) == PROJECT_NAME) &
            (F.col(MasterIngestionLogTable.STAGE_STATUS) == MilStageStatus.SUCCESS) &
            (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(1) == ccp_lei) &
            (F.split(F.col(MasterIngestionLogTable.DATA_FILE_NAME), '_').getItem(5) == 'V' + str(version))
        )
        df_coll = df_stages.collect()

        df_current_stage = df_stages.filter(
            (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.DATA_REPLICATION)
        )
        curr_stage = is_dataframe_non_empty(df_current_stage)

        df = df_stages.filter(
            (F.col(MasterIngestionLogTable.STAGE_NAME) == MilStageName.CONSUME)
        )
        prev_stage = is_dataframe_empty(df)

        self.assertEqual(prev_stage, False)
        self.assertEqual(curr_stage, False)
        self.assertEqual(len(df_coll), 1)


if __name__ == '__main__':
    unittest.main()
