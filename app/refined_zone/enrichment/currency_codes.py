from pyspark.sql import functions as F
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes


def join_submission_table(df, currency_codes_df, submission_table_refined,
                          submission_curr_code_equivalent, alias_name):
    """
    Joins the submission tables with the Currency Codes EDM data, filtered by the input file name .

    :param df: Reporting Header dataframe
    :param currency_codes_df: Currency Codes dataframe
    :param submission_table_refined: Table object
    :param submission_curr_code_equivalent: Column name to use on join
    :param alias_name: Output column name
    :return df: dataframe with currency column added
    """
    condition = [
        F.col(submission_curr_code_equivalent) == F.col(curr_codes.CURRENCY_CODE),
        F.col(submission_table_refined.REPORTING_PERIOD_START) == F.to_date(curr_codes.LOADTIME_TIMESTAMP)
    ]

    df = df.join(currency_codes_df, condition, 'left').select(
        df.columns + [F.when(F.col(curr_codes.CURRENCY_CODE).isNull(),
                             F.lit(False)).otherwise(F.lit(True)).alias(alias_name)])

    return df
