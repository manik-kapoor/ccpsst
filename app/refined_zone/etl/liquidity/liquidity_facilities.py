from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.enrichment import party, currency_codes, country_codes
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.liquidity_facilities import LiquidityFacilitiesRefined as TBL


class LiquidityFacilities(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table H (liquidity facilities) dataframe

        :param df: The liquidity facilities receipts dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return df: dataframe with additional columns from party, currency and country EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.LIQUIDITY_PROVIDER_LEI,
                                         output_full_name=TBL.LIQUIDITY_PROVIDER_FULL_NAME,
                                         output_parent_name=TBL.LIQUIDITY_PROVIDER_ULTIMATE_PARENT_FULL_NAME)

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.ISO_CURRENCY_OBTAINED,
                                                  TBL.ISO_CURRENCY_OBTAINED_EXISTS_EDM)

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.CASH_ISO_CURRENCY_PROVIDED,
                                                  TBL.CASH_ISO_CURRENCY_PROVIDED_EXISTS_EDM)

        df = country_codes.join_submission_table(df, country_codes_df, TBL,
                                                 TBL.COLLATERAL_PROVIDED_ISO_COUNTRYCODE,
                                                 TBL.COLLATERAL_PROVIDED_ISO_COUNTRYCODE_EXISTS_EDM)
        return df
