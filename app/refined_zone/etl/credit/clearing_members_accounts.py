from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.enrichment import party, currency_codes, fx_rates
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.credit.clearing_members_accounts import ClearingMembersAccounts as TBL


class ClearingMembersAccountsCredit(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the credit table Clearing Members Accounts
        dataframe

        :param df: The operational requirements dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return operational requirements dataframe with additional columns from currency EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.CLEARINGMEMBER_LEI,
                                         output_full_name=TBL.EDM_CLEARINGMEMBER_FULL_NAME,
                                         output_parent_name=TBL.EDM_CLEARINGMEMBER_ULTIMATE_PARENT_FULL_NAME)

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.INITIALMARGIN_ISO_CURRENCY,
                                                  TBL.INITIALMARGIN_ISO_CURRENCY_EXISTS_EDM)

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.INITIALMARGIN_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE,
                                                         TBL.EDM_FX_MID_RATE_EXISTS,
                                                         [TBL.PROFIT_AND_LOSS_SCENARIO_AMOUNT],
                                                         [TBL.PROFIT_AND_LOSS_SCENARIO_AMOUNT_GBP])

        return df
