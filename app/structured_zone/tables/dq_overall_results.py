from pyspark.sql.types import StructType, StructField, StringType, TimestampType

from app.common.data_access.data_table import DataTable
from app.constants.tables.overall_results import DQOverallResultsTable as TBL


class DQOverallResults(DataTable):
    """
    The overall summary result from the Data Quality Framework.
    """

    def __init__(self):
        self.table_name = "ti_dq_overall_results_1"
        self.schema = StructType([StructField(TBL.EXECUTION_ID, StringType(), False),
                                  StructField(TBL.CCP_NAME, StringType(), False),
                                  StructField(TBL.SUBMISSION_NAME, StringType(), False),
                                  StructField(TBL.SUBMISSION_TIMESTAMP, TimestampType(), False),
                                  StructField(TBL.RULESET_NAME, StringType(), False),
                                  StructField(TBL.TIMESTAMP, TimestampType(), False),
                                  StructField(TBL.RESULT, StringType(), False)])
