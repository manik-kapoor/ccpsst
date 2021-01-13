from pyspark.sql import functions as F

from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b


def add_columns_from_clearing_members_accounts(df_b, df_tb_enriched):
    """
    Adds the derived columns :[defaultfund,clearingservice,clearingmember_lei,edm_clearingmember_full_name,
    edm_clearingmember_ultimateparent_full_name,account_type,otheraccount_type] from ti_lq_clearingmembersaccounts_1 (
    dataframe df_b) into dataframe df_tb_enriched and returns the enriched dataframe.

    It does it by joining the dataframe df_b with dataframe df_tb_enriched, to be written into the refined zone hive
    database. df_tb_enriched must be one of the data frame for the below tables:
    1. ti_lq_collateralreceived_1
    2. ti_lq_cashpaymentsreceipts_1
    3. ti_lq_physicalsettlements_1

    :param df_b : dataframe corresponding to table ti_lq_clearingmembersaccounts_1
    :param df_tb_enriched : Data frame to be enriched
    :return: dataframe
    """
    new_columns = [tbl_b.DEFAULTFUND, tbl_b.CLEARINGSERVICE, tbl_b.CLEARINGMEMBER_LEI,
                   tbl_b.EDM_CLEARINGMEMBER_FULL_NAME, tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME,
                   tbl_b.ACCOUNT_TYPE, tbl_b.OTHERACCOUNT_TYPE, tbl_b.ACCOUNT_ID]

    grpd_df_b = df_b.select(new_columns).distinct()

    df_tb_enriched = df_tb_enriched.join(grpd_df_b, tbl_b.ACCOUNT_ID, 'LEFT').select(
        grpd_df_b.drop(F.col(tbl_b.ACCOUNT_ID)).columns + df_tb_enriched.columns)
    return df_tb_enriched
