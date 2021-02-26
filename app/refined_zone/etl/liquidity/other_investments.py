from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.enrichment import party, currency_codes, country_codes, fx_rates
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.other_investments import OtherInvestmentsRefined as TBL


class OtherInvestments(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table E (other investments) dataframe

        :param df: The other investments dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return other investments dataframe with additional columns from party, currency and country EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.INVESTMENT_AGENT_LEI,
                                         output_full_name=TBL.EDM_INVESTMENT_AGENT_FULL_NAME,
                                         output_parent_name=TBL.EDM_INVESTMENT_AGENT_ULTIMATE_PARENT_FULL_NAME)

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.INVESTMENT_COUNTERPARTY_LEI,
                                         output_full_name=TBL.EDM_INVESTMENT_COUNTERPARTY_FULL_NAME,
                                         output_parent_name=TBL.EDM_INVESTMENT_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME)

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.INVESTMENT_CUSTODIAN_LEI,
                                         output_full_name=TBL.EDM_INVESTMENT_CUSTODIAN_FULL_NAME,
                                         output_parent_name=TBL.EDM_INVESTMENT_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME)

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.INVESTMENT_CASHVALUE_ISO_CURRENCY,
                                                  TBL.INVESTMENT_CASHVALUE_ISO_CURRENCY_EXISTS_EDM)

        df = country_codes.join_submission_table(df, country_codes_df, TBL,
                                                 TBL.INVESTMENT_ISO_COUNTRYCODE,
                                                 TBL.EDM_INVESTMENT_ISO_COUNTRYCODE_EXISTS_EDM)

        columns_to_calculate = [TBL.UNSTRESSED_VALUE, TBL.INVESTMENT_STRESSED_SCENARIO_VALUE]
        output_columns = [TBL.UNSTRESSED_VALUE_GBP, TBL.INVESTMENT_STRESSED_SCENARIO_VALUE_GBP]

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.INVESTMENT_CASHVALUE_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE, TBL.EDM_FX_MID_RATE_EXISTS,
                                                         columns_to_calculate, output_columns)

        return df
