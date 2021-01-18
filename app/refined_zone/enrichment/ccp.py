from pyspark.sql import functions as F
from pyspark.sql.window import Window
from app.refined_zone.tables.enrichment.ccp import CCPTable


def filter_ccp_dataframe(ccp_df, ccp_name, reporting_period_end):
    condition = (F.col(CCPTable.CCP) == ccp_name) & (F.col(CCPTable.REPORTINGDATE) == reporting_period_end)
    return ccp_df.where(condition)


def extract_credit_quality(df, column, output_columns=None):
    condition = F.when(
        F.upper(F.col(column)) == 'PRIM', 1
    ).when(
        F.upper(F.col(column)) == 'HIGR', 2
    ).when(
        F.upper(F.col(column)) == 'UMGR', 3
    ).when(
        F.upper(F.col(column)) == 'LMGR', 4
    ).when(
        F.upper(F.col(column)) == 'NIGS', 5
    ).when(
        F.upper(F.col(column)) == 'HISP', 6
    ).when(
        F.upper(F.col(column)) == 'SURI', 7
    ).when(
        F.upper(F.col(column)) == 'EXSP', 8
    ).when(
        F.upper(F.col(column)) == 'DFIM', 9
    ).when(
        F.upper(F.col(column)) == 'INDF', 10).otherwise(None)

    ranked_df = df.withColumn('value', condition)
    window = Window.partitionBy([CCPTable.CCP, CCPTable.LEIID]).orderBy(F.col('value').desc())
    ranked_df = ranked_df.withColumn('rank', F.rank().over(window))
    ranked_df = ranked_df.where(F.col('rank') == 1).distinct()

    return ranked_df.select(df.columns) if output_columns is None else ranked_df.select(output_columns)
