import json
import os
import unittest
from datetime import datetime
from decimal import Decimal
from app.common.utils.master_ingestion_log_utils import generate_mil_fxd_fields_manifest

from pyspark.sql.types import *

from app.common import root
from app.common.utils.master_ingestion_log import *
from app.common.constants.constants import HIVE_OVERWRITE
from app.common.data_access.fs import open_file
from app.common.data_access.utils_hive import get_table_name, write_dataframe_to_hive_table
from app.common.utils.core_spark import exclude_columns
from app.common.utils.util_functions import get_file_contents
from app.common.utils.util_functions import load_json_file_as_dict
from app.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents
from app.constants.tables.cr_skininthegame import CrSkinthegameTable as C_TBL
from app.constants.tables.lq_defaultfund_contribution import LqDefaultFundContributionTable as D_TBL
from app.constants.tables.lq_reporting_header import LqReportingHeaderTable as H_TBL
from app.refined_zone.tables.enrichment.party import PartyTable as P_TBL
from app.structured_zone import complete_manifest_config_path
from app.structured_zone.manifest.manifest_parser import extract_values_from_xml_as_dict
from app.structured_zone.xml_ingestion.worker import run_structured
from cicd.utilities.hive import create_database, drop_database
from tests import hws, session, sc
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

database = "test_structured_zone"
ref_database = "test_ref_database_lq"
reporting_header_table = 'ti_lq_reportingheader_1'
reporting_header_table_cr = 'ti_cr_reportingheader_1'
defaultfund_table = 'ti_lq_defaultfundcontribution_1'
skininthegame_table = 'ti_cr_skininthegame_1'
my_path = os.path.abspath(os.path.dirname(__file__))
party_table = 'test_party'
mil_table = "master_ingetion_log"


class TestStructuredZonePipeline(EtlFrameworkSparkTestCase):
    """
    Test case for the ingestion of the XML submission data.
    The test runs with a small subset of a config file.
    """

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

    @staticmethod
    def initialize_mil(manifest_file_name, file_name):
        static_fields_dict = generate_mil_fxd_fields_manifest('1234', None, manifest_file_name, file_name)
        initialize('liquidity_test', hws, static_fields_dict, database=ref_database, table=mil_table)

    def test_xml_pipeline(self):
        file_name = "CMECE_B111111111111A111111_CCPSSTL_2020-02-01T000000_BTL3254981_V1.xml"
        manifest_file_name = 'test_file.manifest'
        config = self.get_file_from_resources('test_xml_config.json')
        submissions = os.path.join('new_submission_data.xml')
        manifest_files_dict = self.get_manifest_values_as_dict(os.path.join(my_path, 'resources/' + manifest_file_name))
        self.initialize_mil(manifest_file_name, file_name)

        run_structured(hws, submissions, load_json_file_as_dict(config), file_name, manifest_files_dict, database,
                       ref_database, party_table, '', '', False)

        expected_header_data = [
            ('F0000000000000000000', 'String', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'), file_name,
             datetime.now(),
             '12345', 'BTL3254981', 2)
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

        expected_lq_rh_data = session.createDataFrame(expected_header_data, schema)

        df = hws.table(get_table_name(database, reporting_header_table))
        self.assertDataFrameEqual(expected_lq_rh_data, df, exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME])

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
        expected_lq_df_data = session.createDataFrame(data, schema)
        df = hws.table(get_table_name(database, defaultfund_table))

        self.assertDataFrameEqual(expected_lq_df_data, df, exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME])

    def test_xml_pipeline_cr(self):
        file_name = 'SPV_90_2020-09-14_11-56-27_CMECE_213800DNG4MAWN176L79_CCPSSTC_2020-14-11T154100_CCPSST0001_V1.xml'
        manifest_file_name = 'test_file_cr.manifest'
        config = self.get_file_from_resources('test_xml_config_cr.json')
        submissions = os.path.join('new_submission_data_cr.xml')
        manifest_files_dict = self.get_manifest_values_as_dict(os.path.join(my_path, 'resources/' + manifest_file_name))
        self.initialize_mil(manifest_file_name, file_name)

        run_structured(hws, submissions, load_json_file_as_dict(config),
                       file_name, manifest_files_dict, database, ref_database, party_table, '', '', False)

        expected_header_data = [
            ('213800DNG4MAWN176L79', 'String', datetime.strptime('1957-08-13', '%Y-%m-%d'),
             datetime.strptime('1957-08-13', '%Y-%m-%d'),
             file_name,
             datetime.now(),
             '12345', 'CCPSST0001', 1)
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

        expected_cr_rh_data = session.createDataFrame(expected_header_data, schema)
        # expected_cr_rh_data = exclude_columns(expected_cr_rh_data,
        #                                       exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]).collect()

        df = hws.table(get_table_name(database, reporting_header_table_cr))
        # df = exclude_columns(df, exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME]).collect()

        self.assertDataFrameEqual(expected_cr_rh_data, df, exclude_cols=[H_TBL.UNIQUE_ID, H_TBL.LOAD_TIME])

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
        expected_cr_skin_data = session.createDataFrame(data, schema)
        df = hws.table(get_table_name(database, skininthegame_table))

        self.assertDataFrameEqual(expected_cr_skin_data, df)

    def setUp(self):
        hws.executeUpdate("set hive.exec.dynamic.partition = true")
        hws.executeUpdate("set hive.exec.dynamic.partition.mode = nonstrict")
        hws.executeUpdate("set hive.tez.container.size = 1024")

        create_database(hws, database)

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

        hws.executeUpdate(statement)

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

        hws.executeUpdate(statement)

        create_database(hws, ref_database)

        statement = """
                    CREATE TABLE IF NOT EXISTS %s.%s (
                    %s STRING, %s TIMESTAMP
                    ) stored as orc
                    """ % (
            ref_database, party_table,
            P_TBL.LEI,
            P_TBL.LOADTIME_TIMESTAMP)

        hws.executeUpdate(statement)
        schema = StructType([StructField(P_TBL.LEI, StringType()),
                             StructField(P_TBL.LOADTIME_TIMESTAMP, TimestampType())])
        party_df = session.createDataFrame(
            [('F0000000000000000000', datetime.strptime('1957-08-13 00:00:00', '%Y-%m-%d %H:%M:%S')),
             ('213800DNG4MAWN176L79', datetime.strptime('1957-08-13 00:00:00', '%Y-%m-%d %H:%M:%S'))], schema)
        write_dataframe_to_hive_table(party_df, ref_database, party_table, HIVE_OVERWRITE)

        statement = """CREATE TABLE IF NOT EXISTS %s.%s (
                        %s STRING, %s STRING, %s STRING, %s TIMESTAMP,
                        %s STRING, %s STRING, %s STRING,%s STRING, %s TIMESTAMP,
                        %s STRING, %s STRING, %s STRING,%s STRING, %s STRING, %s STRING, %s STRING, %s TIMESTAMP,
                        %s STRING)
                        PARTITIONED BY (
                         %s STRING,
                         %s STRING
                        ) stored as orc
                    """ % (
            ref_database, mil_table, MasterIngestionLogTable.INGESTION_ID,
            MasterIngestionLogTable.STAGE_NAME,
            MasterIngestionLogTable.STAGE_MESSAGE,
            MasterIngestionLogTable.STAGE_TIMESTAMP,
            MasterIngestionLogTable.STAGE_STATUS,
            MasterIngestionLogTable.ENTITY_ID,
            MasterIngestionLogTable.ENTITY_NAME,
            MasterIngestionLogTable.ENTITY_REFERENCE,
            MasterIngestionLogTable.SUBMISSION_DATE_TIME,
            MasterIngestionLogTable.SUBMISSION_PACK_ID,
            MasterIngestionLogTable.SUBMISSION_PACK_VERSION,
            MasterIngestionLogTable.NAME,
            MasterIngestionLogTable.REFERENCE,
            MasterIngestionLogTable.ORIGINAL_FILE_UPLOADED,
            MasterIngestionLogTable.MANIFEST_FILE_NAME,
            MasterIngestionLogTable.DATA_FILE_NAME,
            MasterIngestionLogTable.LOADTIME_TIMESTAMP,
            MasterIngestionLogTable.PROJECT_NAME,
            MasterIngestionLogTable.DATASET_NAME,
            MasterIngestionLogTable.LOAD_DATE)

        hws.executeUpdate(statement)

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
        hws.executeUpdate(statement)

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

        hws.executeUpdate(statement)

    def tearDown(self):
        drop_database(hws, database)
        drop_database(hws, ref_database)
        sc.stop()


if __name__ == '__main__':
    unittest.main()
