from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class DRRInv(DataTable):
    def __init__(self):
        self.table_name = "ti_d_rrinv_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("reverse_repo_trade_id", StringType(), False),
                                 StructField("reverse_repo_type", StringType(), False),
                                 StructField("reverse_repo_collateral_type", StringType(), False),
                                 StructField("reverse_repo_counterparty", StringType(), False),
                                 StructField("reverse_repo_investment_agent", StringType(), False),
                                 StructField("reverse_repo_investment_agent_lei", StringType(), False),
                                 StructField("settlement_status", StringType(), False),
                                 StructField("settlement_date_leg_1", StringType(), False),
                                 StructField("settlement_date_leg_2", StringType(), False),
                                 StructField("cash_currency", StringType(), False),
                                 StructField("cash_amount_leg_1", StringType(), False),
                                 StructField("cash_amount_leg_2", StringType(), False),
                                 StructField("collateral_isin_ticker", StringType(), False),
                                 StructField("collateral_maturity_date", StringType(), False),
                                 StructField("collateral_country_code", StringType(), False),
                                 StructField("collateral_currency", StringType(), False),
                                 StructField("collateral_market_value", StringType(), False),
                                 StructField("collateral_stressed_value_scenario_1", StringType(), False),
                                 StructField("collateral_custodian", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
