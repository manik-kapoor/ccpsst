from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable
from app.constants.tables.detailed_results import DQDetailedResultsTable as TBL


class DQDetailedResults(DataTable):
    """
    The results from the Data Quality Framework, broken down by individual failure.
    """

    def __init__(self):
        self.table_name = "ti_dq_detailed_results_1"
        self.schema = StructType([StructField(TBL.EXECUTION_ID, StringType(), False),
                                 StructField(TBL.DIMENSION, StringType(), False),
                                 StructField(TBL.RULE_SEVERITY, StringType(), False),
                                 StructField(TBL.RULE_ID, StringType(), False),
                                 StructField(TBL.RULE_NAME, StringType(), False),
                                 StructField(TBL.RULE_FAILURE_REASON, StringType(), True),
                                 StructField(TBL.TARGET_TABLE, StringType(), False),
                                 StructField(TBL.TARGET_COLUMN, StringType(), False),
                                 StructField(TBL.VALUE, StringType(), True),
                                 StructField(TBL.UNIQUE_ID,  StringType(), True)])
