from pyspark.sql.types import StructType, StructField, StringType, TimestampType

from app.common.data_access.data_table import DataTable
from app.constants.tables.manifest_file import ManifestIngestionLogTable as TBL
from app.common.constants.data_types import basic_data_types as T


class ManifestFileIngestionLogStructured(DataTable):
    def __init__(self):
        self.schema = StructType([StructField(TBL.ENTITY_ID, StringType(), True),
                                  StructField(TBL.ENTITY_NAME, StringType(), True),
                                  StructField(TBL.SUBMISSION_PACK_ID, StringType(), True),
                                  StructField(TBL.NAME, StringType(), True),
                                  StructField(TBL.REFERENCE, StringType(), True),
                                  StructField(TBL.SUBMISSION_DATE_TIME, TimestampType(), True),
                                  StructField(TBL.SUBMISSION_PACK_VERSION, StringType(), True),
                                  StructField(TBL.ORIGINAL_FILE_UPLOADED, StringType(), True),
                                  StructField(TBL.MANIFEST_FILE_NAME, StringType(), True),
                                  StructField(TBL.XML_FILE_NAME, StringType(), True),
                                  StructField(TBL.ENTITY_REFERENCE, StringType(), True),
                                  StructField(TBL.DATASET_NAME, StringType(), True),
                                  StructField(TBL.PROJECT_NAME, StringType(), True)])

        self.columns = [(TBL.ENTITY_ID, T['String']),
                                  (TBL.ENTITY_NAME, T['String']),
                                  (TBL.SUBMISSION_PACK_ID, T['String']),
                                  (TBL.NAME, T['String']),
                                  (TBL.REFERENCE, T['String']),
                                  (TBL.SUBMISSION_DATE_TIME, T['Timestamp']),
                                  (TBL.SUBMISSION_PACK_VERSION, T['String']),
                                  (TBL.ORIGINAL_FILE_UPLOADED, T['String']),
                                  (TBL.MANIFEST_FILE_NAME, T['String']),
                                  (TBL.XML_FILE_NAME, T['String']),
                                  (TBL.ENTITY_REFERENCE, T['String']),
                                  (TBL.DATASET_NAME, T['String'])]

        self.table_name = "ti_manifest_ingestion_log_1"
