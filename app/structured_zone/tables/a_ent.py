from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable


class AEnt(DataTable):
    def __init__(self):
        self.table_name = "ti_a_ent_1"
        self.schema = StructType([StructField("unique_id", StringType(), False),
                                 StructField("file_name", StringType(), False),
                                 StructField("file_submission_date", StringType(), False),
                                 StructField("file_ingestion_date", StringType(), False),
                                 StructField("entity_full_name", StringType(), False),
                                 StructField("entity_lei", StringType(), False),
                                 StructField("ultimate_parent_full_name", StringType(), False),
                                 StructField("ultimate_parent_lei", StringType(), False),
                                 StructField("clearing_member", StringType(), False),
                                 StructField("investment_agent", StringType(), False),
                                 StructField("investment_counterparty", StringType(), False),
                                 StructField("payment_bank", StringType(), False),
                                 StructField("custodian", StringType(), False),
                                 StructField("secured_liquidity_provider_committed", StringType(), False),
                                 StructField("secured_liquidity_provider_uncommitted", StringType(), False),
                                 StructField("unsecured_liquidity_provider_committed", StringType(), False),
                                 StructField("unsecured_liquidity_provider_uncommitted", StringType(), False),
                                 StructField("fx_provider_committed", StringType(), False),
                                 StructField("fx_provider_uncommitted", StringType(), False),
                                 StructField("ccp_name", StringType(), False)])
