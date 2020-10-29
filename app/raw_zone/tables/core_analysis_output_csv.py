from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable
from app.constants.tables.core_analysis import CoreAnalysisOutputTable as tbl


class CoreAnalysis(DataTable):
    def __init__(self):
        self.table_name = "core_analysis_output"
        self.target_table = "ti_core_analysis_output_1"
        self.schema = StructType([StructField(tbl.SUBMISSION_FILENAME, StringType(), False),
                                  StructField(tbl.CCP, StringType(), False),
                                  StructField(tbl.CURRENCY, StringType(), False),
                                  StructField(tbl.PORTING, StringType(), False),
                                  StructField(tbl.INVESTMENTAGENT, StringType(), False),
                                  StructField(tbl.DEFAULT1, StringType(), False),
                                  StructField(tbl.DEFAULT2, StringType(), False),
                                  StructField(tbl.DATE, StringType(), False),
                                  StructField(tbl.SCENARIO, StringType(), False),
                                  StructField(tbl.CASH_DEPOSITS, StringType(), False),
                                  StructField(tbl.COLLATERAL_ACC_LEVEL, StringType(), False),
                                  StructField(tbl.COLLATERAL_CCP_LEVEL, StringType(), False),
                                  StructField(tbl.COLLATERAL_CM_LEVEL, StringType(), False),
                                  StructField(tbl.COMMITED_UNSECURED, StringType(), False),
                                  StructField(tbl.GOVT_BONDS, StringType(), False),
                                  StructField(tbl.OUTRIGHT_PURCHASES, StringType(), False),
                                  StructField(tbl.PHYSICAL_SETTLEMENTS_CASH_IN, StringType(), False),
                                  StructField(tbl.PHYSICAL_SETTLEMENTS_CASH_OUT, StringType(), False),
                                  StructField(tbl.PHYSICAL_SETTLEMENTS_SECURITIES_IN, StringType(), False),
                                  StructField(tbl.PHYSICAL_SETTLEMENTS_SECURITIES_OUT, StringType(), False),
                                  StructField(tbl.REPO_CASH_OUT, StringType(), False),
                                  StructField(tbl.REPO_CASH, StringType(), False),
                                  StructField(tbl.REPO_LIQUIDATION, StringType(), False),
                                  StructField(tbl.SETTLEMENTS_1, StringType(), False),
                                  StructField(tbl.SETTLEMENTS_2, StringType(), False),
                                  StructField(tbl.VM_DEFAULT_1, StringType(), False),
                                  StructField(tbl.VM_DEFAULT_2, StringType(), False),
                                  StructField(tbl.VM_SHORTFALL_1, StringType(), False),
                                  StructField(tbl.VM_SHORTFALL_2, StringType(), False),
                                  StructField(tbl.REPO_CAPACITY_IMPACT, StringType(), False),
                                  StructField(tbl.OPERATIONAL_REQUIREMENTS, StringType(), False),
                                  StructField(tbl.ASSET_EMCUMBRANCE, StringType(), False),
                                  StructField(tbl.BALANCE, StringType(), False)])
