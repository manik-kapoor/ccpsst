from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

from app.common.data_access.data_table import DataTable
from app.constants.tables.submission_signoff import SubmissionSignoffTable as TBL


class SubmissionSignoff(DataTable):
    def __init__(self):
        self.table_name = "ti_submission_signoff_1"
        self.schema = StructType([StructField(TBL.CCP_NAME, StringType(), False),
                                  StructField(TBL.SUBMISSION_NAME, StringType(), False),
                                  StructField(TBL.SUBMISSION_DATE, TimestampType(), False),
                                  StructField(TBL.RULESET_NAME, StringType(), False),
                                  StructField(TBL.VALIDATION_EXECUTION_ID, StringType(), False),
                                  StructField(TBL.VALIDATION_TIMESTAMP, TimestampType(), False),
                                  StructField(TBL.VALIDATION_RESULT, StringType(), False),
                                  StructField(TBL.VALIDATION_ERRORS, IntegerType(), False),
                                  StructField(TBL.VALIDATION_WARNINGS, IntegerType(), False),
                                  StructField(TBL.SIGNOFF_COMMENTS, StringType(), True),
                                  StructField(TBL.SIGNOFF_FILESITE_LINK, StringType(), True),
                                  StructField(TBL.SIGNOFF_STATUS, StringType(), True),
                                  StructField(TBL.SIGNOFF_TIMESTAMP, TimestampType(), False)])
