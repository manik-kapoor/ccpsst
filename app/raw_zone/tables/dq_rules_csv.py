from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from app.common.data_access.data_table import DataTable
from app.constants.tables.rules import DQRulesTable as TBL


class DQRulesCSV(DataTable):
    def __init__(self):
        self.schema = StructType([StructField(TBL.RULE_ID, StringType(), True),
                                  StructField(TBL.RULE_CATEGORY, StringType(), True),
                                  StructField(TBL.RULE_SEVERITY, StringType(), True),
                                  StructField(TBL.RULE_NAME, StringType(), True),
                                  StructField(TBL.RULE_TYPE, StringType(), True),
                                  StructField(TBL.SOURCE_TABLE, StringType(), True),
                                  StructField(TBL.SOURCE_COLUMN, StringType(), True),
                                  StructField(TBL.TARGET_TABLE, StringType(), True),
                                  StructField(TBL.TARGET_COLUMN, StringType(), True),
                                  StructField(TBL.TERTIARY_TABLE, StringType(), True),
                                  StructField(TBL.TERTIARY_COLUMN, StringType(), True),
                                  StructField(TBL.VALUES, StringType(), True),
                                  StructField(TBL.RULE_TYPE_VALUE, IntegerType(), True),
                                  StructField(TBL.SELF_COLUMN_JOIN, StringType(), True),
                                  StructField(TBL.START_VALUE_DATE, StringType(), True),
                                  StructField(TBL.END_VALUE_DATE, StringType(), True)])
