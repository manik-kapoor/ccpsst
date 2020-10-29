from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class HLiqFac(DataTable):
    def __init__(self):
        self.table_name = "ti_h_liqfac_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("liquidity_provider_lei", StringType(), False),
                                 StructField("commitment_type", StringType(), False),
                                 StructField("security_type", StringType(), False),
                                 StructField("liquidity_term", StringType(), False),
                                 StructField("first_usable", StringType(), False),
                                 StructField("currency_obtained", StringType(), False),
                                 StructField("cash_currency_provided", StringType(), False),
                                 StructField("collateral_provided_country_code", StringType(), False),
                                 StructField("liquidity_amount", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
