from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone import clearing_members_table
from app.refined_zone.derivatives import clearing_members_accounts as cma
from app.refined_zone.enrichment import fx_rates
from app.refined_zone.enrichment import party, currency_codes
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.cash_payments_receipts import CashPaymentsReceiptsRefined as TBL


class CashPaymentsReceipts(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table F (cash payments receipts) dataframe

        :param df: The cash payments receipts dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes framework
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return cash payments receipts dataframe with additional columns from party, currency EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.ASSOCIATED_PAYMENTBANK_LEI,
                                         output_full_name=TBL.EDM_ASSOCIATED_PAYMENTBANK_FULL_NAME,
                                         output_parent_name=TBL.EDM_ASSOCIATED_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME)
        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.BACKUP_PAYMENTBANK_LEI,
                                         output_full_name=TBL.EDM_BACKUP_PAYMENTBANK_FULL_NAME,
                                         output_parent_name=TBL.EDM_BACKUP_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME)
        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.ISO_CURRENCY,
                                                  TBL.ISO_CURRENCY_EXISTS_EDM)

        df = cma.add_columns_from_clearing_members_accounts(dfs[clearing_members_table][0], df)

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE, TBL.EDM_FX_MID_RATE_EXISTS,
                                                         [TBL.PAYMENT_RECEIPT_AMOUNT],
                                                         [TBL.PAYMENT_RECEIPT_AMOUNT_GBP])

        return df
