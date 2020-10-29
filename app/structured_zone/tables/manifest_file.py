from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable
from app.constants.tables.manifest_file import ManifestIngestionLogTable as TBL


class ManifestFileIngestionLog(DataTable):
    def __init__(self):
        self.table_name = "ti_manifest_ingestion_log_1"
        self.schema = StructType([StructField(TBL.SUBMISSION_PACK_VERSION, StringType(), True),
                                  StructField(TBL.SUBMISSION_DATE_TIME, StringType(), True),
                                  StructField(TBL.ENTITY_NAME, StringType(), True),
                                  StructField(TBL.NAME, StringType(), True),
                                  StructField(TBL.REFERENCE, StringType(), True),
                                  StructField(TBL.ORIGINAL_FILE_UPLOADED, StringType(), True),
                                  StructField(TBL.XML_FILE_NAME, StringType(), True),
                                  StructField(TBL.ENTITY_ID, StringType(), True),
                                  StructField(TBL.SUBMISSION_PACK_ID, StringType(), True),
                                  StructField(TBL.ENTITY_REFERENCE, StringType(), True),
                                  StructField(TBL.DATASET_NAME, StringType(), True)])
