from pyspark.sql import functions as F
from pyspark.sql.window import Window

from app.refined_zone.tables.credit.ccp_member_entities import CCPMemberEntities as TBL
from app.refined_zone.tables.enrichment.ccp import CCPTable


def join_ccp_dataframe(df, ccp_df):
    """
    Joins the ccp dataframe with the submission dataframe
    :param df: The submission dataframe
    :param ccp_df: The ccp dataframe
    :return: Submission dataframe with the credit quality rating from the ccp
    """
    ccp_df = extract_credit_quality(ccp_df, CCPTable.CREDITQUALITY)
    joined_df = df.join(ccp_df, F.col(TBL.ENTITY_LEI) == F.col(CCPTable.LEIID), 'left')
    joined_df = joined_df.withColumnRenamed(CCPTable.CREDITQUALITY, TBL.CCP_CM_CREDIT_RATING)
    return joined_df.select(df.columns + [TBL.CCP_CM_CREDIT_RATING])


def extract_credit_quality(df, input_column):
    """
    Ranks the ccp according to the credit quality for each ccp and lei and returns a dataframe with the
    highest ranks
    :param df: CCP Dataframe
    :param input_column: Input column
    :return: Data frame filtered
    """
    condition = F.when(
        F.upper(F.col(input_column)) == 'PRIM', 1
    ).when(
        F.upper(F.col(input_column)) == 'HIGR', 2
    ).when(
        F.upper(F.col(input_column)) == 'UMGR', 3
    ).when(
        F.upper(F.col(input_column)) == 'LMGR', 4
    ).when(
        F.upper(F.col(input_column)) == 'NIGS', 5
    ).when(
        F.upper(F.col(input_column)) == 'HISP', 6
    ).when(
        F.upper(F.col(input_column)) == 'SURI', 7
    ).when(
        F.upper(F.col(input_column)) == 'EXSP', 8
    ).when(
        F.upper(F.col(input_column)) == 'DFIM', 9
    ).when(
        F.upper(F.col(input_column)) == 'INDF', 10).otherwise(None)

    ranked_df = df.withColumn('value', condition)

    window = Window.partitionBy([CCPTable.CCP, CCPTable.LEIID]).orderBy(F.col('value').desc())
    ranked_df = ranked_df.withColumn('rank', F.rank().over(window))
    ranked_df = ranked_df.where(F.col('rank') == 1).distinct()
    return ranked_df.select(df.columns)
