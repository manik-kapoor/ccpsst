from app.refined_zone.etl.refined_table import RefinedTable
from app.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.tables.credit.account_position_equities import AccountPositionEquities as TBL
from app.refined_zone.enrichment import currency_codes, fx_rates, party
from app.refined_zone.derivatives import clearing_members_accounts as cma
from app.refined_zone import clearing_members_table_cr


class AccountPositionEquityDerivative(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the credit table Account position equity derivative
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
                                                  TBL.ISO_CURRENCY,
                                                  TBL.ISO_CURRENCY_EXISTS_EDM)

        df = cma.add_columns_from_clearing_members_accounts(dfs[clearing_members_table_cr][0], df)

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE, TBL.EDM_FX_MID_RATE_EXISTS,
                                                         [TBL.VALUE],
                                                         [TBL.VALUE_GBP])
        return df
