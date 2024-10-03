import os
import unittest
import uuid
from datetime import datetime
from pyspark.sql.types import *

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import write_dataframe_to_hive_table, drop_database
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as mil, MilStageMessage, \
    MilStageStatus, MilStageName

from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil

temp_db_guid = uuid.uuid4().hex
ref_database = "test_reference_db_%s" % temp_db_guid
mil_table_name = "master_ingestion_log"
my_path = os.path.abspath(os.path.dirname(__file__))


class TestMasterIngestionLogUtils(EtlFrameworkSparkTestCase):
    """
    Test cases for the Master Ingestion Log update with new entry and to check stage entry in MIL table
    """

    def setUp(cls):
        EtlFrameworkSparkTestCase.initialize_spark_session()
        cls.sc.setLogLevel("INFO")

        cls.data = [
            ('F0000000000000000001', MilStageName.REFINED, MilStageMessage.HDFS_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1', 'CCP-SST',
             'CCPSTL')
        ]

        cls.fields = [
            StructField(mil.INGESTION_ID, StringType()),
            StructField(mil.STAGE_NAME, StringType()),
            StructField(mil.STAGE_MESSAGE, StringType()),
            StructField(mil.STAGE_TIMESTAMP, TimestampType()),
            StructField(mil.STAGE_STATUS, StringType()),
            StructField(mil.DATA_FILE_NAME, StringType()),
            StructField(mil.PROJECT_NAME, StringType()),
            StructField(mil.DATASET_NAME, StringType())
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
                    %s TIMESTAMP,
                    %s STRING,
                    %s STRING,
                    %s STRING,
                    %s STRING                                          
                )
                stored as orc
                """ % (
            ref_database, mil_table_name, mil.INGESTION_ID, mil.STAGE_NAME, mil.STAGE_MESSAGE, mil.STAGE_TIMESTAMP,
            mil.STAGE_STATUS, mil.DATA_FILE_NAME,
            mil.PROJECT_NAME, mil.DATASET_NAME)

        cls.hive_warehouse_session.executeUpdate(sql)

        write_dataframe_to_hive_table(cls.mil_df, ref_database, mil_table_name, HIVE_APPEND)

    def tearDown(self):
        self.sc.stop()
        drop_database(self.hive_warehouse_session, ref_database)

    def test_mil_update(self):
        data = [
            ('F0000000000000000001', MilStageName.CONSUME, MilStageMessage.HDFS_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1', 'CCP-SST',
             'CCPSTL')
        ]
        fields = [
            StructField(mil.INGESTION_ID, StringType()),
            StructField(mil.STAGE_NAME, StringType(), False),
            StructField(mil.STAGE_MESSAGE, StringType(), False),
            StructField(mil.STAGE_TIMESTAMP, TimestampType(), False),
            StructField(mil.STAGE_STATUS, StringType(), False),
            StructField(mil.DATA_FILE_NAME, StringType()),
            StructField(mil.PROJECT_NAME, StringType()),
            StructField(mil.DATASET_NAME, StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        actual_df = update_mil(self.mil_df, MilStageName.CONSUME, MilStageMessage.HDFS_SUCCESS, MilStageStatus.SUCCESS)

        self.assertDataFrameEqual(df, actual_df, exclude_cols=[mil.STAGE_TIMESTAMP])

    def test_mil_check_stage_entry(self):
        get_mil_df = get_master_ingestion_log(self.hive_warehouse_session, ref_database, mil_table_name, 'CMECE_213800DNG4MAWN176L80_CCPSTL_2020-10-27T112115_CCPSTL00013_V1',
                                              MilStageName.CONSUME,
                                              MilStageName.REFINED,
                                              '', '',
                                              False, 'file.zip', 'dev')

        self.assertDataFrameEqual(get_mil_df, self.mil_df, exclude_cols=[mil.STAGE_TIMESTAMP])


if __name__ == '__main__':
    unittest.main()
