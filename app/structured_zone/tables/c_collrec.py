from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class CCollRec(DataTable):
    def __init__(self):
        self.table_name = "ti_c_collrec_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("default_fund", StringType(), False),
                                 StructField("clearing_service", StringType(), False),
                                 StructField("clearing_member_lei", StringType(), False),
                                 StructField("account_type", StringType(), False),
                                 StructField("account_id", StringType(), False),
                                 StructField("collateral_type", StringType(), False),
                                 StructField("collateral_isin_ticker", StringType(), False),
                                 StructField("collateral_country_code", StringType(), False),
                                 StructField("collateral_maturity", StringType(), False),
                                 StructField("collateral_custodian", StringType(), False),
                                 StructField("collateral_currency", StringType(), False),
                                 StructField("collateral_market_value", StringType(), False),
                                 StructField("collateral_cover_value", StringType(), False),
                                 StructField("collateral_stressed_value_scenario_1", StringType(), False),
                                 StructField("collateral_permitted_usage", StringType(), False),
                                 StructField("collateral_permitted_usage_id", StringType(), False),
                                 StructField("collateral_first_usable", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
