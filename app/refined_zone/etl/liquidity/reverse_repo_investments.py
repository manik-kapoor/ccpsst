from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.enrichment import party, currency_codes, country_codes, fx_rates
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.reverse_repo_Investments import ReverseRepoInvestmentsRefined as TBL


class ReverseRepoInvestments(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table D (reverse repo investments) dataframe

        :param df: The reverse repo investments dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df : The currency codes dataframe
        :param country_codes_df : The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe        :param fx_rates_df: The FX Rates dataframe
        :return df : dataframe with additional columns from party, fxrates, currency and country EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        # Party
        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.REVERSEREPO_COUNTERPARTY_LEI,
                                         output_full_name=TBL.EDM_REVERSEREPO_COUNTERPARTY_FULL_NAME,
                                         output_parent_name=TBL.EDM_REVERSEREPO_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME)

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.REVERSEREPO_INVESTMENTAGENT_LEI,
                                         output_full_name=TBL.EDM_REVERSEREPO_INVESTMENTAGENT_FULL_NAME,
                                         output_parent_name=TBL.EDM_REVERSEREPO_INVESTMENTAGENT_ULTIMATE_PARENT_FULL_NAME)

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.COLLATERAL_CUSTODIAN_LEI,
                                         output_full_name=TBL.EDM_COLLATERAL_CUSTODIAN_FULL_NAME,
                                         output_parent_name=TBL.EDM_COLLATERAL_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME)

        # Country and Currency codes
        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.CASH_ISO_CURRENCY,
                                                  TBL.CASH_ISO_CURRENCY_EXISTS_EDM)

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.COLLATERAL_ISO_CURRENCY,
                                                  TBL.COLLATERAL_ISO_CURRENCY_EXISTS_EDM)

        df = country_codes.join_submission_table(df, country_codes_df, TBL,
                                                 TBL.COLLATERAL_ISO_COUNTRY_CODE,
                                                 TBL.COLLATERAL_ISO_COUNTRY_CODE_EXISTS_EDM)

        # FX Rates
        columns_to_calculate = [TBL.CASH_AMOUNTLEG_1, TBL.CASH_AMOUNTLEG_2]
        output_columns = [TBL.CASH_AMOUNTLEG_1_GBP, TBL.CASH_AMOUNTLEG_2_GBP]

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.CASH_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE_LEG,
                                                         TBL.EDM_FX_MID_RATE_LEG_EXISTS,
                                                         columns_to_calculate, output_columns)

        columns_to_calculate = [TBL.COLLATERAL_MARKET_VALUE, TBL.COLLATERAL_STRESSED_SCENARIO_VALUE]
        output_columns = [TBL.COLLATERAL_MARKET_VALUE_GBP, TBL.COLLATERAL_STRESSED_SCENARIO_VALUE_GBP]

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.COLLATERAL_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE_MARKET_VALUE,
                                                         TBL.EDM_FX_MID_RATE_MARKET_VALUE_EXISTS,
                                                         columns_to_calculate, output_columns)

        return df
