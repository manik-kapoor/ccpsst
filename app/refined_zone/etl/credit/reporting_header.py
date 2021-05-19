from pyspark.sql import functions as F

from app.refined_zone.enrichment import party
from app.refined_zone.etl.refined_table import RefinedTable


class ReportingHeaderCredit(RefinedTable):

    def transform(self, df, party_df):
        """
        Applies all the transformations in the refined zone to the reporting header dataframe

        :param df: The reporting header dataframe
        :param party_df: The Party dataframe
        :return df: new party column added to reporting header dataframe
        """
        df = party.join_reporting_header(F.broadcast(df), party_df)

        return df
