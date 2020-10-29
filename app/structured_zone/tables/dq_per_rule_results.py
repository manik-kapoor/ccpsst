from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable
from app.constants.tables.per_rule_results import DQPerRuleResultsTable as TBL


class DQPerRuleResults(DataTable):
    """
    The results from the Data Quality Framework, broken down by rule.
    """

    def __init__(self):
        self.table_name = "ti_dq_per_rule_results_1"
        self.schema = StructType([StructField(TBL.EXECUTION_ID, StringType(), False),
                                 StructField(TBL.RULE_ID, StringType(), False),
                                 StructField(TBL.RESULT, StringType(), False)])
