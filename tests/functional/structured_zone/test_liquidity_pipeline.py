import json
import os
import unittest
import uuid
from datetime import datetime
from decimal import Decimal

from etl_framework.common.constants.constants import HIVE_OVERWRITE, HIVE_APPEND
from etl_framework.common.data_access.fs import open_file
from etl_framework.common.data_access.utils_hive import get_table_name, drop_database, write_dataframe_to_hive_table
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable, MilStageName, MilStageMessage, \
    MilStageStatus
from etl_framework.common.utils.shell_interface import execute_terminal_command
from etl_framework.common.utils.util_functions import get_file_contents, load_json_file_as_dict
from etl_framework.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents
from etl_framework.common.utils.xml_utilities.xml_parser import extract_values_from_xml_as_dict
from pyspark.sql.types import StructType, StructField, StringType, DateType, TimestampType, IntegerType, DecimalType

from app.common import root
from app.constants.tables.lq_defaultfund_contribution import LqDefaultFundContributionTable as D_TBL
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable as H_TBL
from app.refined_zone.tables.enrichment.party import PartyTable as P_TBL
from app.structured_zone import complete_manifest_config_path
from app.structured_zone.xml_ingestion.worker import run_structured
from tests.utils import test_setup
from tests.utils.test_setup import create_database

temp_db_guid = uuid.uuid4().hex
database = "test_structured_zone_%s" % temp_db_guid
ref_database = "test_ref_database_lq_%s" % temp_db_guid
reporting_header_table = 'ti_lq_reportingheader_1'
defaultfund_table = 'ti_lq_defaultfundcontribution_1'

my_path = os.path.abspath(os.path.dirname(__file__))
party_table = 'test_party'
mil_table = "master_ingestion_log"


class TestStructuredZoneLiquidityPipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        TestStructuredZoneLiquidityPipeline.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests())

        create_database(cls.hive_warehouse_session, database)

        statement = """
                    CREATE TABLE IF NOT EXISTS %s.%s (
                    %s STRING,
                    %s STRING,
                    %s DATE,
                    %s DATE,
                    %s STRING,
                    %s TIMESTAMP,
                    %s STRING,
                    %s STRING,
                    %s INT
                    ) stored as orc
                    """ % (
            database, reporting_header_table,
            H_TBL.CCP_LEI,
            H_TBL.CCP_NAME,
            H_TBL.REPORTING_PERIOD_START,
            H_TBL.REPORTING_PERIOD_END,
            H_TBL.FILE_NAME,
            H_TBL.LOAD_TIME,
            H_TBL.UNIQUE_ID,
            H_TBL.REFERENCE,
            H_TBL.VERSION)

        cls.hive_warehouse_session.executeUpdate(statement)

        statement = """
                    CREATE TABLE IF NOT EXISTS %s.%s (
                    %s STRING, %s STRING,
                    %s STRING, %s DECIMAL(38,2),
                    %s STRING, %s DATE, %s DATE)

                    PARTITIONED BY (
                        %s STRING,
                        %s STRING,
                        %s INT
                    ) stored as orc
                    """ % (
            database, defaultfund_table,
            D_TBL.CLEARING_MEMBER_LEI,
            D_TBL.ISO_CURRENCY,
            D_TBL.DEFAULTFUND,
            D_TBL.DEFAULTFUND_CONTRIBUTION_VALUE,
            D_TBL.UNIQUE_ID,
            D_TBL.REPORTING_PERIOD_START,
            D_TBL.REPORTING_PERIOD_END,
            D_TBL.CCP_LEI,
            D_TBL.REFERENCE,
            D_TBL.VERSION)

        cls.hive_warehouse_session.executeUpdate(statement)

        create_database(cls.hive_warehouse_session, ref_database)

        statement = """
                    CREATE TABLE IF NOT EXISTS %s.%s (
                    %s STRING, %s STRING, %s DATE
                    ) stored as orc
                    """ % (
            ref_database, party_table,
            P_TBL.FILE_NAME,
            P_TBL.LEI,
            P_TBL.FILE_DATE)

        cls.hive_warehouse_session.executeUpdate(statement)
        schema = StructType([StructField(P_TBL.FILE_NAME, StringType()),
                             StructField(P_TBL.LEI, StringType()),
                             StructField(P_TBL.FILE_DATE, DateType())])
        party_df = cls.sparkSession.createDataFrame(
            [('party.csv', 'F0000000000000000000', datetime.strptime('1957-08-13', '%Y-%m-%d')),
             ('party.csv', '213800DNG4MAWN176L79', datetime.strptime('1957-08-13', '%Y-%m-%d'))], schema)
        write_dataframe_to_hive_table(party_df, ref_database, party_table, HIVE_OVERWRITE)

        statement = """CREATE TABLE IF NOT EXISTS %s.%s (
                                %s STRING, %s STRING, %s STRING, %s TIMESTAMP,
                                %s STRING, %s STRING, %s STRING, %s STRING
                                ) stored as orc
                            """ % (
            ref_database, mil_table, MasterIngestionLogTable.INGESTION_ID,
            MasterIngestionLogTable.STAGE_NAME,
            MasterIngestionLogTable.STAGE_MESSAGE,
            MasterIngestionLogTable.STAGE_TIMESTAMP,
            MasterIngestionLogTable.STAGE_STATUS,
            MasterIngestionLogTable.DATA_FILE_NAME,
            MasterIngestionLogTable.PROJECT_NAME,
            MasterIngestionLogTable.DATASET_NAME)

        cls.hive_warehouse_session.executeUpdate(statement)
        mil_fields = [
            StructField(MasterIngestionLogTable.INGESTION_ID, StringType()),
            StructField(MasterIngestionLogTable.STAGE_NAME, StringType()),
            StructField(MasterIngestionLogTable.STAGE_MESSAGE, StringType()),
            StructField(MasterIngestionLogTable.STAGE_TIMESTAMP, TimestampType()),
            StructField(MasterIngestionLogTable.STAGE_STATUS, StringType()),
            StructField(MasterIngestionLogTable.DATA_FILE_NAME, StringType()),
            StructField(MasterIngestionLogTable.PROJECT_NAME, StringType()),
            StructField(MasterIngestionLogTable.DATASET_NAME, StringType())
        ]
        schema_mil = StructType(mil_fields)
        data_mil = [
            ('1234', MilStageName.VALIDATION, MilStageMessage.VALIDATION_SUCCESS, datetime.now(),
             MilStageStatus.SUCCESS, 'CMECE_B111111111111A111111_CCPSTL_2020-02-01T000000_BTL3254981_V1', 'CCP-SST',
             'CCPSTL')
        ]
        df_mil = cls.sparkSession.createDataFrame(data_mil, schema_mil)
        write_dataframe_to_hive_table(df_mil, ref_database, mil_table, HIVE_APPEND)

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", '*.xml'])
        drop_database(cls.hive_warehouse_session, database)
        drop_database(cls.hive_warehouse_session, ref_database)

    @staticmethod
    def get_file_from_resources(file_name):
        resource = 'resources/%s' % file_name
        file_path = os.path.join(os.path.dirname(__file__), resource)
        return file_path

    @staticmethod
    def get_manifest_values_as_dict(manifest_path):
        manifest_file_contents = get_file_contents(manifest_path)
        manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_contents)
        manifest_config = json.loads(open_file(package_path=root, file_path=complete_manifest_config_path).read())
        values_dict = extract_values_from_xml_as_dict(manifest_element_tree, manifest_config, 'tag_value',
                                                      'path_to_tag', 'tag_name', 'column_name')
        return values_dict

    def test_xml_pipeline(self):
        """
        Test case for the ingestion of the XML submission data.
        The test runs with a small subset of a config file.
        """
        file_name = "CMECE_B111111111111A111111_CCPSTL_2020-02-01T000000_BTL3254981_V1"
        manifest_file_name = 'test_file.manifest'
        config = self.get_file_from_resources('test_xml_config.json')
        submissions = self.get_file_from_resources('new_submission_data.xml')
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", '*.xml'])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-put", submissions])

        submissions = os.path.join('new_submission_data.xml')
        manifest_files_dict = self.get_manifest_values_as_dict(os.path.join(my_path, 'resources/' + manifest_file_name))

        run_structured('dev', self.hive_warehouse_session, submissions, load_json_file_as_dict(config), file_name,
                       manifest_files_dict,
                       database, ref_database, party_table, ref_database, mil_table, '', '', False, 'zip_file_name')

        expected_header_data = [
            ('F0000000000000000000', 'String', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             file_name, datetime.now(), '12345', 'BTL3254981', 2)
        ]

        fields = [
            StructField(H_TBL.CCP_LEI, StringType()),
            StructField(H_TBL.CCP_NAME, StringType()),
            StructField(H_TBL.REPORTING_PERIOD_START, DateType()),
            StructField(H_TBL.REPORTING_PERIOD_END, DateType()),
            StructField(H_TBL.FILE_NAME, StringType()),
            StructField(H_TBL.LOAD_TIME, TimestampType()),
            StructField(H_TBL.UNIQUE_ID, StringType()),
            StructField(H_TBL.REFERENCE, StringType()),
            StructField(H_TBL.VERSION, IntegerType())
        ]

        schema = StructType(fields)

        expected_lq_rh_data = self.sparkSession.createDataFrame(expected_header_data, schema)

        df = self.hive_warehouse_session.table(get_table_name(database, reporting_header_table))
        exclude_cols = [H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]
        cols_to_use = [col for col in df.columns if col not in exclude_cols]

        self.assertDataFrameEqual(expected_lq_rh_data.select(cols_to_use), df.select(cols_to_use))

        data = [
            ('F0000000000000000000', 'AAA', 'String', Decimal(0),
             '1234', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             'F0000000000000000000', 'BTL3254981', 2),
            ('F0000000000000000001', 'AAA', 'String', Decimal(0),
             '1234', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             'F0000000000000000000', 'BTL3254981', 2)
        ]

        fields = [
            StructField(D_TBL.CLEARING_MEMBER_LEI, StringType()),
            StructField(D_TBL.ISO_CURRENCY, StringType()),
            StructField(D_TBL.DEFAULTFUND, StringType()),
            StructField(D_TBL.DEFAULTFUND_CONTRIBUTION_VALUE, DecimalType(38, 2)),
            StructField(D_TBL.UNIQUE_ID, StringType()),
            StructField(D_TBL.REPORTING_PERIOD_START, DateType()),
            StructField(D_TBL.REPORTING_PERIOD_END, DateType()),
            StructField(D_TBL.CCP_LEI, StringType()),
            StructField(D_TBL.REFERENCE, StringType()),
            StructField(D_TBL.VERSION, IntegerType())
        ]

        schema = StructType(fields)

        expected_lq_df_data = self.sparkSession.createDataFrame(data, schema)
        df = self.hive_warehouse_session.table(get_table_name(database, defaultfund_table))
        exclude_cols = [H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]
        cols_to_use = [col for col in df.columns if col not in exclude_cols]

        self.assertDataFrameEqual(expected_lq_df_data.select(cols_to_use), df.select(cols_to_use))


if __name__ == '__main__':
    unittest.main()
