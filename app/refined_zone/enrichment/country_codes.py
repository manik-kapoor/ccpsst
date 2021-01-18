from pyspark.sql import functions as F
from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes


def join_submission_table(df, country_codes_df, submission_table_refined,
                          submission_country_code_equivalent, alias_name):
    """
    Joins the submission tables with the Country Codes EDM data, filtered by the input file name .

    :param df: Reporting Header dataframe
    :param country_codes_df: Country codes dataframe
    :param submission_table_refined: Table object
    :param submission_country_code_equivalent: Column name to use on join
    :param alias_name: Output column name
    :return df: dataframe with country column added
    """
    condition = [
        F.col(submission_country_code_equivalent) == F.col(count_codes.ISO_3_DIGIT_CODE),
        F.col(submission_table_refined.REPORTING_PERIOD_START) == F.to_date(count_codes.LOADTIME_TIMESTAMP)
    ]

    df = df.join(country_codes_df, condition, 'left').select(
        df.columns + [F.when(F.col(count_codes.ISO_3_DIGIT_CODE).isNull(),
                             F.lit(False)).otherwise(F.lit(True)).alias(alias_name)])

    return df
