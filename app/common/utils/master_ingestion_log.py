# TODO: Migrate to ETL v2 for Hub2
"""
Provides functions to insert records to an Ingestion Log Hive table
"""
import sys

from datetime import datetime
from pyspark.sql import types as T

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.constants.date_formats import DATE_PYTHON_FORMAT, DATE_FORMAT
from etl_framework.common.data_access.utils_hive import write_dataframe_to_hive_table, get_table_partitions
from etl_framework.common.utils.util_functions import not_empty, not_none

# Store attributes at module level so that they don't need to be re-specified as arguments as each insert is done

_database_details = {'hc': None, 'database': None, 'table': None}

_fixed_fields = {'ingestion_id': None, 'entity_id': None, 'entity_name': None, 'entity_reference': None,
                 'submission_date_time': None, 'submission_pack_id': None, 'submission_pack_version': None,
                 'name': None, 'reference': None, 'original_file_uploaded': None, 'manifest_file_name': None,
                 'data_file_name': None, 'load_time_timestamp': None, 'dataset_name': None, 'load_date': None}


class MilStageName(object):
    """Provides standard values for stage_name"""

    INITIATION = 'Initiation'
    UNZIPPING = 'Unzipping'
    VALIDATION = 'Validation'
    HDFS = 'HDFS'
    HIVE = 'Hive'
    REFINED = 'Refined'
    CONSUME = 'Consume'
    STRUCTURED = 'Structured'


class MilStageStatus(object):
    """Provides standard values for stage_status"""

    SUCCESS = 'Success'
    FAILURE = 'Failure'


class MilStageMessage(object):
    """Provides standard values for stage_message"""

    INITIATION_SUCCESS = 'Initiation successful'
    INITIATION_FAILURE = 'Initiation failed'
    UNZIPPING_SUCCESS = 'Unzip successful'
    UNZIPPING_FAILURE = 'Unzip failed'
    VALIDATION_SUCCESS = 'Validation successful'
    VALIDATION_FAILURE = 'Validation completed but file invalid'
    HDFS_SUCCESS = 'File ingestion to HDFS successful'
    HDFS_FAILURE = 'File ingestion to HDFS failed'
    HIVE_SUCCESS = 'Data load to Hive successful'
    HIVE_FAILURE = 'Data load to Hive failed'


class MasterIngestionLogTable(object):
    """Provides column names in master_ingestion_log table"""

    INGESTION_ID = 'ingestion_id'
    STAGE_NAME = 'stage_name'
    STAGE_MESSAGE = 'stage_message'
    STAGE_TIMESTAMP = 'stage_timestamp'
    STAGE_STATUS = 'stage_status'
    ENTITY_ID = 'entity_id'
    ENTITY_NAME = 'entity_name'
    ENTITY_REFERENCE = 'entity_reference'
    SUBMISSION_DATE_TIME = 'submission_date_time'
    SUBMISSION_PACK_ID = 'submission_pack_id'
    SUBMISSION_PACK_VERSION = 'submission_pack_version'
    NAME = 'name'
    REFERENCE = 'reference'
    ORIGINAL_FILE_UPLOADED = 'original_file_uploaded'
    MANIFEST_FILE_NAME = 'manifest_file_name'
    DATA_FILE_NAME = 'data_file_name'
    LOADTIME_TIMESTAMP = 'loadtime_timestamp'
    PROJECT_NAME = 'project_name'
    DATASET_NAME = 'dataset_name'
    LOAD_DATE = 'load_date'


_master_ingestion_log_table_fields = [
    T.StructField(MasterIngestionLogTable.INGESTION_ID, T.StringType()),
    T.StructField(MasterIngestionLogTable.STAGE_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.STAGE_MESSAGE, T.StringType()),
    T.StructField(MasterIngestionLogTable.STAGE_TIMESTAMP, T.TimestampType()),
    T.StructField(MasterIngestionLogTable.STAGE_STATUS, T.StringType()),
    T.StructField(MasterIngestionLogTable.ENTITY_ID, T.StringType()),
    T.StructField(MasterIngestionLogTable.ENTITY_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.ENTITY_REFERENCE, T.StringType()),
    T.StructField(MasterIngestionLogTable.SUBMISSION_DATE_TIME, T.TimestampType()),
    T.StructField(MasterIngestionLogTable.SUBMISSION_PACK_ID, T.StringType()),
    T.StructField(MasterIngestionLogTable.SUBMISSION_PACK_VERSION, T.StringType()),
    T.StructField(MasterIngestionLogTable.NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.REFERENCE, T.StringType()),
    T.StructField(MasterIngestionLogTable.ORIGINAL_FILE_UPLOADED, T.StringType()),
    T.StructField(MasterIngestionLogTable.MANIFEST_FILE_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.DATA_FILE_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.LOADTIME_TIMESTAMP, T.TimestampType()),
    T.StructField(MasterIngestionLogTable.PROJECT_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.DATASET_NAME, T.StringType()),
    T.StructField(MasterIngestionLogTable.LOAD_DATE, T.StringType())
]

"""
## Helper Methods
"""


def get_static_fields_dict():
    """
    Provides dictionary to use for fixed_field_values argument to initialize(...)
    :return: static_fields_dict
    """
    return _fixed_fields.copy()


def get_master_ingestion_log_schema():
    """
    Returns struct containing column definitions in master_ingestion_log table, for use as dataset schema
    :return: schema
    """
    return T.StructType(_master_ingestion_log_table_fields)


"""
## Main Methods
"""


def initialize(env, hc, fixed_field_values, database=None, table=None):
    """
    Initialises the master ingestion log details for this ingestion
    The field values supplied will be inserted into each row, these are static values that don't vary with the ingestion
    stage being logged

    - :param env: [mandatory] environment name: dev, sys, uat, liv
    - :param hc: [mandatory] hive context
    - :param fixed_field_values: dictionary containing the following items
        - ingestion_id: [mandatory] unique identifier for ingestion of a single file
        - entity_id: [optional, None allowed] identifier of the entity if applicable to this dataset, e.g. LEI
        - entity_name: [optional, None allowed] name of the entity if applicable to this dataset
        - entity_reference: [optional, None allowed] reference of the entity if applicable to this dataset
        - submission_date_time: [optional, None allowed] date and time data was submitted if applicable
        - submission_pack_id: [optional, None allowed] identifier assigned to the submission by BEEDS if applicable
        - submission_pack_version: [optional, None allowed] version of submission pack in BEEDS
        - name: [optional, None allowed] name of this submission if applicable
        - reference: [optional, None allowed] reference of this set of data if applicable
        - original_file_uploaded: [optional, None allowed] name of original file uploaded (e.g. name of zip file)
        - manifest_file_name: [optional, None allowed] name of the manifest file if applicable
        - data_file_name: [mandatory] name of the data file (e.g. XML file)
        - load_time_timestamp: [mandatory] date and time file started to be loaded
        - project_name: [mandatory] name of the project, e.g. 'GMD', 'CCP'
        - dataset_name: [mandatory] name of the dataset, e.g. 'PSD', 'BTL'
        - load_date: [mandatory] date the files was loaded as a string in format 'YYYY-MM-DD'
    - :param database: database name, [optional if not specified uses boe_<env>_ref_data]
    - :param table: table name, [optional if not specified uses master_ingestion_log]
    - :return: None
    """

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """

        parameters_populated = (not_none(param=env) and
                                not_none(param=hc) and
                                not_none(param=fixed_field_values) and
                                not_empty(param=env) and
                                not_empty(param=fixed_field_values))

        if parameters_populated:
            mandatory_field_values_populated = (not_none(param=fixed_field_values['ingestion_id']) and
                                                not_none(param=fixed_field_values['data_file_name']) and
                                                not_none(param=fixed_field_values['load_time_timestamp']) and
                                                not_none(param=fixed_field_values['project_name']) and
                                                not_none(param=fixed_field_values['dataset_name']) and
                                                not_none(param=fixed_field_values['load_date']))
        else:
            mandatory_field_values_populated = False

        return parameters_populated and mandatory_field_values_populated

    def initialize_database_details_and_fixed_fields():
        # TODO: Use the data_governance database when this is migrated to Hub2 (using ref_data database for Hub1)
        if database is None:
            env_database = {'dev': 'boe_dev_ref_data', 'sys': 'boe_sys_ref_data', 'uat': 'boe_uat_ref_data',
                            'liv': 'boe_liv_ref_data'}
            _database_details['database'] = env_database.get(env, 'boe_dev_ref_data')
        else:
            _database_details['database'] = database

        if table is None:
            _database_details['table'] = 'master_ingestion_log'
        else:
            _database_details['table'] = table

        _database_details['hc'] = hc

        _fixed_fields['ingestion_id'] = fixed_field_values['ingestion_id']
        _fixed_fields['entity_id'] = fixed_field_values['entity_id']
        _fixed_fields['entity_name'] = fixed_field_values['entity_name']
        _fixed_fields['entity_reference'] = fixed_field_values['entity_reference']
        _fixed_fields['submission_date_time'] = fixed_field_values['submission_date_time']
        _fixed_fields['submission_pack_id'] = fixed_field_values['submission_pack_id']
        _fixed_fields['submission_pack_version'] = fixed_field_values['submission_pack_version']
        _fixed_fields['name'] = fixed_field_values['name']
        _fixed_fields['reference'] = fixed_field_values['reference']
        _fixed_fields['original_file_uploaded'] = fixed_field_values['original_file_uploaded']
        _fixed_fields['manifest_file_name'] = fixed_field_values['manifest_file_name']
        _fixed_fields['data_file_name'] = fixed_field_values['data_file_name']
        _fixed_fields['load_time_timestamp'] = fixed_field_values['load_time_timestamp']
        _fixed_fields['project_name'] = fixed_field_values['project_name']
        _fixed_fields['dataset_name'] = fixed_field_values['dataset_name']
        _fixed_fields['load_date'] = fixed_field_values['load_date']

        # Check load_date is in correct format YYYY-MM-DD
        try:
            datetime.strptime(fixed_field_values['load_date'], DATE_PYTHON_FORMAT)
        except ValueError:
            raise Exception('fixed_field_values.load_date has incorrect date string format. It should be YYYY-MM-DD')

    if validate_inputs():
        initialize_database_details_and_fixed_fields()
    else:
        sys.exit("master_ingestion_log.initialize: invalid arguments - mandatory parameter(s) missing/None")


def load_ingestion_log_record(stage_name, stage_message, stage_timestamp, stage_status):
    """
    Load a record to the master ingestion log table.
    NB initialize needs to have been called first in order to set fixed field values

    - :param stage_name: [mandatory] stage of ingestion process
    - :param stage_message: [mandatory] message describing stage
    - :param stage_timestamp: [mandatory] time of event - can be either a datetime or a string
    - :param stage_status: [mandatory] stage status e.g. success or fail
    - :return: None
    """

    def validate_inputs():
        """
        Runs a set of validation rules on inputs before execution

        - :return: True if all rules passed or false if one rule fails
        """

        parameters_populated = (not_none(param=stage_name) and
                                not_none(param=stage_message) and
                                not_none(param=stage_timestamp) and
                                not_none(param=stage_status) and
                                not_empty(param=stage_name) and
                                not_empty(param=stage_message) and
                                not_empty(param=stage_status))

        return parameters_populated

    def insert_record():
        """
        Inserts the record into the master ingestion log table
        :return: None
        """
        if _database_details['hc'] is None:
            raise Exception('hc is None, initialize must be called first to set hc etc.')

        hc = _database_details['hc']

        # Ensure that timestamp fields are datetime type
        submission_date_time = _fixed_fields['submission_date_time']
        load_time_timestamp = _fixed_fields['load_time_timestamp']

        if stage_timestamp is not None and not isinstance(stage_timestamp, datetime):
            stage_timestamp_ts = datetime.strptime(stage_timestamp, DATE_FORMAT)
        else:
            stage_timestamp_ts = stage_timestamp

        if submission_date_time is not None and not isinstance(submission_date_time, datetime):
            submission_date_time = datetime.strptime(submission_date_time, DATE_FORMAT)

        if load_time_timestamp is not None and not isinstance(load_time_timestamp, datetime):
            load_time_timestamp = datetime.strptime(load_time_timestamp, DATE_FORMAT)

        data = [(_fixed_fields['ingestion_id'], stage_name, stage_message, stage_timestamp_ts, stage_status,
                 _fixed_fields['entity_id'], _fixed_fields['entity_name'], _fixed_fields['entity_reference'],
                 submission_date_time, _fixed_fields['submission_pack_id'], _fixed_fields['submission_pack_version'],
                 _fixed_fields['name'], _fixed_fields['reference'], _fixed_fields['original_file_uploaded'],
                 _fixed_fields['manifest_file_name'], _fixed_fields['data_file_name'], load_time_timestamp,
                 _fixed_fields['project_name'], _fixed_fields['dataset_name'], _fixed_fields['load_date'])]

        df = hc.session().createDataFrame(data, get_master_ingestion_log_schema())

        # etl_cs.insert_into_table(hive_warehouse_session=hc, database=_database_details['database'],
        #                       table=_database_details['table'], df=df)
        write_dataframe_to_hive_table(df, _database_details['database'], _database_details['table'], HIVE_APPEND,
                                      partitions=get_table_partitions(hive_warehouse_session=hc,
                                                                      database=_database_details['database'],
                                                                      table=_database_details['table']))

    if validate_inputs():
        insert_record()
    else:
        sys.exit("master_ingestion_log.load_ingestion_log_record: invalid arguments-mandatory argument(s) missing/None")
