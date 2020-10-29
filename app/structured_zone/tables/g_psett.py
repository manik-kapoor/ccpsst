from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class GPSett(DataTable):
    def __init__(self):
        self.table_name = "ti_g_psett_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("date", StringType(), False),
                                 StructField("default_fund", StringType(), False),
                                 StructField("clearing_service", StringType(), False),
                                 StructField("clearing_member_lei", StringType(), False),
                                 StructField("account_type", StringType(), False),
                                 StructField("account_id", StringType(), False),
                                 StructField("isin_ticker", StringType(), False),
                                 StructField("isin_ticker_main_currency", StringType(), False),
                                 StructField("cash_leg_currency", StringType(), False),
                                 StructField("direction_of_settlement_requirement", StringType(), False),
                                 StructField("cash_amount", StringType(), False),
                                 StructField("market_value_of_non_cash_leg", StringType(), False),
                                 StructField("value_of_non_cash_leg_under_scenario_1", StringType(), False),
                                 StructField("value_of_non_cash_leg_under_scenario_2", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
