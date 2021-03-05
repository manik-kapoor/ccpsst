from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone import clearing_members_table
from app.refined_zone.derivatives import clearing_members_accounts as cma
from app.refined_zone.enrichment import currency_codes, fx_rates
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.physical_settlements import PhysicalSettlementsRefined as TBL


class PhysicalSettlements(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table G (physical settlements) dataframe

        :param df: The physical settlements dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes dataframe
        :param country_codes_df: The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return dataframe with additional columns from party, currency EDM data.
        """

        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.INSTRUMENT_MAIN_ISO_CURRENCY,
                                                  TBL.INSTRUMENT_MAIN_ISO_CURRENCY_EXISTS_EDM)
        df = currency_codes.join_submission_table(df, currency_codes_df, TBL,
                                                  TBL.CASHLEG_ISO_CURRENCY,
                                                  TBL.CASHLEG_ISO_CURRENCY_EXISTS_EDM)

        df = cma.add_columns_from_clearing_members_accounts(dfs[clearing_members_table][0], df)

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.CASHLEG_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE_CASHLEG,
                                                         TBL.EDM_FX_MID_RATE_CASHLEG_EXISTS,
                                                         [TBL.CASH_AMOUNT],
                                                         [TBL.CASH_AMOUNT_GBP])

        columns_to_calculate = [TBL.MARKET_VALUE_OF_NONCASHLEG, TBL.VALUE_OF_NONCASHLEG_UNDER_SCENARIO]
        output_columns = [TBL.MARKET_VALUE_OF_NONCASHLEG_GBP, TBL.VALUE_OF_NONCASHLEG_UNDER_SCENARIO_GBP]

        df = fx_rates.join_submission_table_with_fxrates(df, fx_rates_df, TBL.INSTRUMENT_MAIN_ISO_CURRENCY,
                                                         TBL.EDM_FX_MID_RATE_INSTRUMENT_MAIN,
                                                         TBL.EDM_FX_MID_RATE_INSTRUMENT_MAIN_EXISTS,
                                                         columns_to_calculate,
                                                         output_columns)

        return df
