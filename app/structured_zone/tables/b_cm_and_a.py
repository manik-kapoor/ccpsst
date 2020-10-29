from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class BCmAndA(DataTable):
    def __init__(self):
        self.table_name = "ti_b_cm_and_a_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("default_fund", StringType(), False),
                                 StructField("clearing_service", StringType(), False),
                                 StructField("clearing_member_lei", StringType(), False),
                                 StructField("account_type", StringType(), False),
                                 StructField("account_id", StringType(), False),
                                 StructField("initial_margin_currency", StringType(), False),
                                 StructField("p_and_l_amount_scenario_1", StringType(), False),
                                 StructField("p_and_l_amount_scenario_2", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
