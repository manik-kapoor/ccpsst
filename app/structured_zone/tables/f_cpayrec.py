from pyspark.sql.types import StructType, StructField, StringType

from app.common.data_access.data_table import DataTable
from app.constants.tables.f_cpayrec import FCPayRecTable as tbl

class FCPayRec(DataTable):
    def __init__(self):
        self.table_name = "ti_f_cpayrec_1"
        self.schema = StructType([StructField(tbl.UNIQUE_ID, StringType(), False),
                                 StructField(tbl.FILE_NAME, StringType(), False),
                                 StructField(tbl.FILE_SUBMISSION_DATE, StringType(), False),
                                 StructField(tbl.FILE_INGESTION_DATE, StringType(), False),
                                 StructField(tbl.DATE, StringType(), False),
                                 StructField(tbl.SCENARIO, StringType(), False),
                                 StructField(tbl.DEFAULT_FUND, StringType(), False),
                                 StructField(tbl.CLEARING_SERVICE, StringType(), False),
                                 StructField(tbl.CLEARING_MEMBER_LEI, StringType(), False),
                                 StructField(tbl.ACCOUNT_TYPE, StringType(), False),
                                 StructField(tbl.ACCOUNT_ID, StringType(), False),
                                 StructField(tbl.FLOW_TYPE, StringType(), False),
                                 StructField(tbl.DIRECTION, StringType(), False),
                                 StructField(tbl.CURRECY, StringType(), False),
                                 StructField(tbl.AMOUNT, StringType(), False),
                                 StructField(tbl.ASSOCIATED_PAYMENT_BANK, StringType(), False),
                                 StructField(tbl.PAYMENT_BANK_LEI, StringType(), False),
                                 StructField(tbl.BACKUP_PAYMENT_BANK_LEI, StringType(), False),
                                 StructField(tbl.CCP_NAME, StringType(), False)])
