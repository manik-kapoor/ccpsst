import json
import os
import unittest
import uuid
from datetime import datetime
from decimal import Decimal

from etl_framework.common.constants.constants import HIVE_OVERWRITE, HIVE_APPEND
from etl_framework.common.data_access.fs import open_file
from etl_framework.common.data_access.utils_hive import get_table_name, drop_database, write_dataframe_to_hive_table
from etl_framework.common.utils.core_spark import exclude_columns
from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable, MilStageName, MilStageMessage, \
    MilStageStatus
from etl_framework.common.utils.shell_interface import execute_terminal_command
from etl_framework.common.utils.util_functions import get_file_contents, load_json_file_as_dict
from etl_framework.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents
from etl_framework.common.utils.xml_utilities.xml_parser import extract_values_from_xml_as_dict
from pyspark.sql.types import StructType, StructField, StringType, DateType, TimestampType, IntegerType, DecimalType

from app.common import root
from app.constants.tables.cr_skininthegame import CrSkinthegameTable as C_TBL
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable as H_TBL
from app.refined_zone.tables.enrichment.party import PartyTable as P_TBL
from app.structured_zone import complete_manifest_config_path
from app.structured_zone.xml_ingestion.worker import run_structured
from tests.utils import test_setup
from tests.utils.test_setup import create_database

temp_db_guid = uuid.uuid4().hex
database = "test_structured_zone_cr_%s" % temp_db_guid
ref_database = "test_ref_database_cr_%s" % temp_db_guid
reporting_header_table_cr = 'ti_cr_reportingheader_1'
skininthegame_table = 'ti_cr_skininthegame_1'
my_path = os.path.abspath(os.path.dirname(__file__))
party_table = 'test_party'
mil_table = "master_ingestion_log"


class TestStructuredZoneCreditPipeline(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        TestStructuredZoneCreditPipeline.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests())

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
            database, reporting_header_table_cr,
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
                     %s DATE, %s DATE)

                     PARTITIONED BY (
                         %s STRING,
                         %s STRING,
                         %s INT
                     ) stored as orc
                     """ % (
            database, skininthegame_table,
            C_TBL.DEFAULTFUND,
            C_TBL.CLEARINGSERVICE,
            C_TBL.ISO_CURRENCY,
            C_TBL.SITG_AMOUNT,
            C_TBL.REPORTING_PERIOD_START,
            C_TBL.REPORTING_PERIOD_END,
            C_TBL.CCP_LEI,
            C_TBL.REFERENCE,
            C_TBL.VERSION)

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
                                        %s STRING, %s STRING, %s STRING ,%s STRING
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
             MilStageStatus.SUCCESS, 'CMECE_213800DNG4MAWN176L79_CCPSTC_2020-14-11T154100_CCPSST0001_V1', 'CCP-SST',
             'CCPSTC')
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

    def test_xml_pipeline_cr(self):
        """
        Test case for the ingestion of the XML submission data.
        The test runs with a small subset of a config file.
        """
        config = self.get_file_from_resources('test_xml_config_cr.json')

        manifest_file_name = 'test_file_cr.manifest'
        file_name = 'CMECE_213800DNG4MAWN176L79_CCPSTC_2020-14-11T154100_CCPSST0001_V1'
        manifest_files_dict = self.get_manifest_values_as_dict(os.path.join(my_path, 'resources/' + manifest_file_name))

        submissions = self.get_file_from_resources('new_submission_data_cr.xml')
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", '*.xml'])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-put", submissions])

        #submissions = os.path.join('new_submission_data_cr.xml')
        run_structured('dev', self.hive_warehouse_session, submissions, load_json_file_as_dict(config), file_name,
                       manifest_files_dict,
                       database, ref_database, party_table, ref_database, mil_table, '', '', False, 'zip_file_name')

        expected_header_data = [
            ('213800DNG4MAWN176L79', 'String', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             file_name, datetime.now(), '12345', 'CCPSST0001', 1)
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

        expected_cr_rh_data = self.sparkSession.createDataFrame(expected_header_data, schema)
        expected_cr_rh_data = exclude_columns(expected_cr_rh_data,
                                              exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]).collect()

        df = self.hive_warehouse_session.table(get_table_name(database, reporting_header_table_cr))
        df = exclude_columns(df, exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]).collect()

        self.assertListEqual(expected_cr_rh_data, df)

        data = [
            ('A', 'A', 'AAA', Decimal(0), datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             '213800DNG4MAWN176L79', 'CCPSST0001', 1),
            ('B', 'A', 'AAA', Decimal(0), datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             '213800DNG4MAWN176L79', 'CCPSST0001', 1)
        ]

        fields = [
            StructField(C_TBL.DEFAULTFUND, StringType()),
            StructField(C_TBL.CLEARINGSERVICE, StringType()),
            StructField(C_TBL.ISO_CURRENCY, StringType()),
            StructField(C_TBL.SITG_AMOUNT, DecimalType(38, 2)),
            StructField(C_TBL.REPORTING_PERIOD_START, DateType()),
            StructField(C_TBL.REPORTING_PERIOD_END, DateType()),
            StructField(C_TBL.CCP_LEI, StringType()),
            StructField(C_TBL.REFERENCE, StringType()),
            StructField(C_TBL.VERSION, IntegerType())
        ]

        schema = StructType(fields)
        expected_cr_skin_data = self.sparkSession.createDataFrame(data, schema).collect()
        df = self.hive_warehouse_session.table(get_table_name(database, skininthegame_table)).collect()

        self.assertListEqual(expected_cr_skin_data, df)


if __name__ == '__main__':
    unittest.main()
