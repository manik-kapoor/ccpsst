from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class EOInv(DataTable):
    def __init__(self):
        self.table_name = "ti_e_oinv_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("investment_type", StringType(), False),
                                 StructField("investment_agent", StringType(), False),
                                 StructField("investment_agent_lei", StringType(), False),
                                 StructField("investment_counterparty_lei", StringType(), False),
                                 StructField("investment_custodian_lei", StringType(), False),
                                 StructField("investment_isin_ticker", StringType(), False),
                                 StructField("investment_maturity_date", StringType(), False),
                                 StructField("investment_country_code", StringType(), False),
                                 StructField("investment_cash_value_currency", StringType(), False),
                                 StructField("investment_cash_value", StringType(), False),
                                 StructField("investment_market_value", StringType(), False),
                                 StructField("investment_stressed_value_scenario_1", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
