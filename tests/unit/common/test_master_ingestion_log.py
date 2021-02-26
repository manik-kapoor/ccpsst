import unittest

from datetime import datetime
from pyspark.sql import SparkSession
from pyspark_llap import HiveWarehouseSession

from cicd.utilities.hive import drop_database
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars
from etl_framework.common.utils import master_ingestion_log as mil
from etl_framework.common.utils.master_ingestion_log import MasterIngestionLogTable as cols
from etl_framework.common.constants.date_formats import DATE_FORMAT

database = "test_db_mil"


class TestMasterIngestionLog(EtlFrameworkSparkTestCase):
    @classmethod
    def setUpClass(cls):
        define_extra_jars()

        sparkSession = (
            SparkSession.builder
                .appName("TestEtlFramework")
                .master("yarn")
                .config("hive.exec.dynamic.partition", "true")
                .config("hive.exec.dynamic.partition.mode", "nonstrict")
                .config("spark.sql.orc.impl", "native")
                .config("spark.sql.hive.convertMetastoreOrc", "true")
                .config("spark.sql.hive.llap", "true")
                .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.sparkSession = sparkSession
        cls.sc = cls.sparkSession.sparkContext
        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")

        cls.sc.setLogLevel("INFO")

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()
        drop_database(cls.hive_warehouse_session, database)

    def exclude_columns(self, df, exclude_cols):
        """
        Exclude columns from dataframe
        :param df: dataframe
        :param exclude_cols: column list to exclude
        :return: modified dataframe
        """
        keep_columns = filter(lambda col: col not in exclude_cols, df.columns)
        df_modified= df.select(keep_columns)
        return df_modified

    def _initialize_with_dict(self, hc, env, row_dict, database, table):
        """
        Helper function to call master_ingestion_log.initialize with the details in the dictionary
        :param env Environment
        :param hc Hive Context
        :param database Database name
        :param table Table name
        :param row_dict Dictionary containing field values for the row in master_ingestion_log
        :return: None
        """
        mil.initialize(env=env, hc=hc, fixed_field_values=row_dict, database=database, table=table)

    def _get_valid_fixed_field_values_dict(self):
        """
        Helper function to gets a dictionary of valid fixed field values for use in initialize
        :return: field_values_dict dictionary containing fixed field values
        """
        field_values_dict = mil.get_static_fields_dict()

        field_values_dict['ingestion_id'] = 'IID'
        field_values_dict['entity_id'] = 'EID'
        field_values_dict['entity_name'] = 'EN'
        field_values_dict['entity_reference'] = 'ER'
        field_values_dict['submission_date_time'] = datetime.strptime('2020-07-09 05:00:00', DATE_FORMAT)
        field_values_dict['submission_pack_id'] = 'SPI'
        field_values_dict['submission_pack_version'] = '1'
        field_values_dict['name'] = 'name'
        field_values_dict['reference'] = 'ref'
        field_values_dict['original_file_uploaded'] = 'Test.zip'
        field_values_dict['manifest_file_name'] = 'Test.manifest'
        field_values_dict['data_file_name'] = 'Test.xml'
        field_values_dict['load_time_timestamp'] = datetime.strptime('2020-07-09 11:00:00', DATE_FORMAT)
        field_values_dict['project_name'] = 'PN'
        field_values_dict['dataset_name'] = 'DS'
        field_values_dict['load_date'] = '2020-07-09'

        return field_values_dict

    def _create_test_database_and_table(self):
        """
        create test database and table

        :return: i. database name, ii. table name, iii. schema for the table
        """

        table = "test_master_ingestion_log"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)

        self.hive_warehouse_session.executeUpdate('DROP TABLE IF EXISTS %s.%s' % (database, table))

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
            %s STRING,
            %s TIMESTAMP,
            %s STRING,
            %s STRING,
            %s STRING,
            %s STRING,
            %s STRING,
            %s STRING,
            %s STRING,
            %s TIMESTAMP                       
        )
        PARTITIONED BY (%s STRING, %s STRING, %s STRING) stored as orc
        """ % (database, table, cols.INGESTION_ID, cols.STAGE_NAME, cols.STAGE_MESSAGE, cols.STAGE_TIMESTAMP,
               cols.STAGE_STATUS, cols.ENTITY_ID, cols.ENTITY_NAME, cols.ENTITY_REFERENCE, cols.SUBMISSION_DATE_TIME,
               cols.SUBMISSION_PACK_ID, cols.SUBMISSION_PACK_VERSION, cols.NAME, cols.REFERENCE,
               cols.ORIGINAL_FILE_UPLOADED, cols.MANIFEST_FILE_NAME, cols.DATA_FILE_NAME, cols.LOADTIME_TIMESTAMP,
               cols.PROJECT_NAME, cols.DATASET_NAME, cols.LOAD_DATE)
        self.hive_warehouse_session.executeUpdate(sql)

        schema = mil.get_master_ingestion_log_schema()

        return [database, table, schema]

    def test_a_load_ingestion_log_record_before_initialize_raises_error(self):
        """
        Test loading an ingestion log record before calling initialize, should error and not insert record
        """

        # Set the details for this stage
        stage_name = mil.MilStageName.VALIDATION
        stage_message = mil.MilStageMessage.VALIDATION_SUCCESS
        stage_status = mil.MilStageStatus.SUCCESS
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        self.assertRaises(BaseException, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_initialize(self):
        """
        Test calling initialize, that all arguments get stored correctly in the module
        """

        exp = self._get_valid_fixed_field_values_dict()

        env = 'dev'

        database, table, schema, = self._create_test_database_and_table()

        expected_database_details = {'hc': self.hive_warehouse_session, 'database': database, 'table': table}

        mil.initialize(env=env, hc=self.hive_warehouse_session, fixed_field_values=exp, database=database, table=table)

        self.assertEqual(mil._fixed_fields, exp)
        self.assertEqual(mil._database_details, expected_database_details)

    def test_load_ingestion_log_record(self):
        """
        Test loading an ingestion log record
        """

        # Create the test database and table and get the table schema
        database, table, schema, = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = 'Validation successful'
        stage_status = 'Success'
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        data = [(exp['ingestion_id'], stage_name, stage_message, stage_timestamp, stage_status, exp['entity_id'],
                 exp['entity_name'], exp['entity_reference'], exp['submission_date_time'], exp['submission_pack_id'],
                 exp['submission_pack_version'], exp['name'], exp['reference'], exp['original_file_uploaded'],
                 exp['manifest_file_name'], exp['data_file_name'], exp['load_time_timestamp'], exp['project_name'],
                 exp['dataset_name'], exp['load_date'])]

        expected = self.hive_warehouse_session.session().createDataFrame(data, schema)
        expected = self.exclude_columns(expected, ['stage_timestamp', 'submission_date_time', 'loadtime_timestamp']).collect()
        mil.load_ingestion_log_record(stage_name=stage_name, stage_message=stage_message,
                                      stage_timestamp=stage_timestamp, stage_status=stage_status)
        self.hive_warehouse_session.setDatabase(database)
        actual = self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table)
        actual = self.exclude_columns(actual, ['stage_timestamp', 'submission_date_time', 'loadtime_timestamp']).collect()

        self.assertListEqual(actual, expected)


    def test_load_ingestion_log_record_with_invalid_date_formats_raises_error(self):
        """
        Test loading an ingestion log record with invalid date formats, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        exp['submission_date_time'] = 'Invalid!! 9 July 2020 06:00'

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = 'Validation successful'
        stage_status = 'Success'
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        self.assertRaises(ValueError, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_invalid_stage_timestamp_raises_error(self):
        """
        Test loading an ingestion log record with invalid stage timestamp, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = 'Validation successful'
        stage_status = 'Success'
        stage_timestamp = 'Invalid date format'

        self.assertRaises(ValueError, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_blank_stage_name_raises_error(self):
        """
        Test loading an ingestion log record with blank stage name, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = None
        stage_message = 'Validation successful'
        stage_status = 'Success'
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        self.assertRaises(BaseException, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_blank_stage_message_raises_error(self):
        """
        Test loading an ingestion log record with blank stage message, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = None
        stage_status = 'Success'
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        self.assertRaises(BaseException, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_blank_stage_status_raises_error(self):
        """
        Test loading an ingestion log record with blank stage status, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = 'Validation successful'
        stage_status = None
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        self.assertRaises(BaseException, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_blank_stage_timestamp_raises_error(self):
        """
        Test loading an ingestion log record with blank stage timestamp, should error and not insert record
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = 'Validation'
        stage_message = 'Validation successful'
        stage_status = 'Success'
        stage_timestamp = None

        self.assertRaises(BaseException, mil.load_ingestion_log_record, stage_name, stage_message, stage_timestamp,
                          stage_status)

    def test_load_ingestion_log_record_with_optional_fields_blank(self):
        """
        Test loading an ingestion log record with all optional fields blank, should be allowed
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        exp['entity_id'] = None
        exp['entity_name'] = None
        exp['entity_reference'] = None
        exp['submission_date_time'] = None
        exp['submission_pack_id'] = None
        exp['submission_pack_version'] = None
        exp['name'] = None
        exp['reference'] = None
        exp['manifest_file_name'] = None

        self._initialize_with_dict(env=env, hc=self.hive_warehouse_session, row_dict=exp, database=database,
                                   table=table)

        # Set the details for this stage
        stage_name = mil.MilStageName.INITIATION
        stage_message = mil.MilStageMessage.INITIATION_SUCCESS
        stage_status = mil.MilStageStatus.SUCCESS
        stage_timestamp = datetime.utcnow().replace(microsecond=0)

        data = [(exp['ingestion_id'], stage_name, stage_message, stage_timestamp, stage_status, exp['entity_id'],
                 exp['entity_name'], exp['entity_reference'], exp['submission_date_time'], exp['submission_pack_id'],
                 exp['submission_pack_version'], exp['name'], exp['reference'], exp['original_file_uploaded'],
                 exp['manifest_file_name'], exp['data_file_name'], exp['load_time_timestamp'], exp['project_name'],
                 exp['dataset_name'], exp['load_date'])]

        expected = self.hive_warehouse_session.session().createDataFrame(data, schema)
        expected = self.exclude_columns(expected, ['stage_timestamp', 'submission_date_time', 'loadtime_timestamp']).collect()
        mil.load_ingestion_log_record(stage_name=stage_name, stage_message=stage_message,
                                      stage_timestamp=stage_timestamp, stage_status=stage_status)

        actual = self.hive_warehouse_session.executeQuery('SELECT * FROM ' + database + '.' + table)
        actual = self.exclude_columns(actual, ['stage_timestamp', 'submission_date_time' ,'loadtime_timestamp']).collect()

        self.assertListEqual(actual, expected)

    def test_initialize_with_env_blank_raises_error(self):
        """
        Test initializing with env(ironment) blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = None

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_hc_none_raises_error(self):
        """
        Test initializing with hc (Hive context) set to None, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        self.assertRaises(BaseException, mil.initialize, env, None, exp, database, table)

    def test_initialize_with_ingestion_id_blank_raises_error(self):
        """
        Test initializing with ingestion id blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()

        exp['ingestion_id'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_data_file_name_blank_raises_error(self):
        """
        Test initializing with data_file_name blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['data_file_name'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_load_time_timestamp_blank_raises_error(self):
        """
        Test initializing with data_file_name blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['load_time_timestamp'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_project_name_blank_raises_error(self):
        """
        Test initializing with project_name blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['project_name'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_dataset_name_blank_raises_error(self):
        """
        Test initializing with dataset_name blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['dataset_name'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_load_date_blank_raises_error(self):
        """
        Test initializing with load_date blank, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['load_date'] = None

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)

    def test_initialize_with_load_date_incorrect_format_raises_error(self):
        """
        Test initializing with load_date in incorrect format, raises error
        """

        # Create the test database and table and get the table schema
        database, table, schema = self._create_test_database_and_table()

        env = 'dev'

        # Initialize master_ingestion_log
        exp = self._get_valid_fixed_field_values_dict()
        exp['load_date'] = '20-Jul-2020'

        self.assertRaises(BaseException, mil.initialize, env, self.hive_warehouse_session, exp, database, table)


if __name__ == '__main__':
    unittest.main()
