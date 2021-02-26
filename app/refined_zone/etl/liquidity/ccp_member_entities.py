from etl_framework.common.utils.utils_spark import add_columns_from_other_dataframe
from app.refined_zone.enrichment import party
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.tables.liquidity.ccp_member_entities import CCPMemberEntitiesRefined as TBL


class CCPMemberEntities(RefinedTable):

    def transform(self, df, rh_df, party_df=None, currency_codes_df=None, country_codes_df=None, dfs=None,
                  fx_rates_df=None, ccp_df=None):
        """
        Applies all the transformations in the refined zone to the table A (ccp member entities) dataframe

        :param df: The ccp member entities dataframe
        :param rh_df: The Reporting Header dataframe
        :param party_df: The Party dataframe
        :param currency_codes_df: The currency codes dataframe
        :param country_codes_df: The country codes dataframe
        :param dfs: The list of other rz transformed dataframes
        :param fx_rates_df: The FX Rates dataframe
        :param ccp_df: The CCP Dataframe
        :return ccp member entities dataframe with additional columns from party EDM data.
        """
        df = add_columns_from_other_dataframe(df, rh_df, [TBL.EDM_CCP_NAME])

        df = party.join_submission_table(df, party_df, TBL,
                                         input_column_name=TBL.ENTITY_LEI,
                                         output_full_name=TBL.EDM_ENTITY_FULL_NAME,
                                         output_parent_name=TBL.EDM_ULTIMATEPARENT_FULL_NAME)
        return df
