from functools import reduce
from typing import List

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

from etl_framework.common.utils.utils_spark import is_dataframe_empty
from etl_framework.common.constants.constants import BOE, GBP
from app.refined_zone.constants.currency_code_constants import CNH, CNY
from app.refined_zone.tables.enrichment.fxrates import FXRates as FX_TBL


def _prepare_fx_rates(fxrates: DataFrame) -> DataFrame:
    """
    Reduces FX history to one BOE/GBP row per quote currency.

    The refined pipeline expects one effective FX rate per currency. Some runtime stacks can surface multiple
    historical rows, so this helper keeps the latest available row for each quote currency before the join.
    """
    filtered_fx_rates = fxrates.filter(
        (F.upper(F.col(FX_TBL.DATA_PROVIDER)) == BOE) & (F.col(FX_TBL.BASE_CURRENCY_CODE) == GBP)
    )

    latest_rate_window = Window.partitionBy(FX_TBL.QUOTE_CURRENCY_CODE).orderBy(
        F.col(FX_TBL.PRICE_DATE).desc(),
        F.col(FX_TBL.MID_PRICE).desc()
    )

    return filtered_fx_rates.withColumn('_fx_rate_rank', F.row_number().over(latest_rate_window)).filter(
        F.col('_fx_rate_rank') == 1
    ).drop('_fx_rate_rank')


def _join_dataframes(df: DataFrame, fxrates: DataFrame, iso_currency: str) -> DataFrame:
    """
    Join the submission table dataframe with the fx rates dataframe filtered by the GBP currency code and BOE
    data provider

    :param df: Table Dataframe
    :param fxrates: FX Rates Dataframe
    :param iso_currency: Key to use on join
    :return: Joined dataframe
    """
    fx_rates = _prepare_fx_rates(fxrates)

    if is_dataframe_empty(fx_rates.filter(F.col(FX_TBL.QUOTE_CURRENCY_CODE) == CNH)):
        df = df.withColumn(
            'iso_currency_temporary_column',
            F.when(df[iso_currency] == CNH, CNY).otherwise(df[iso_currency])
        )
        join_condition = [
            F.col('iso_currency_temporary_column') == F.col(FX_TBL.QUOTE_CURRENCY_CODE)
        ]
        joined_df = df.join(fx_rates, join_condition, 'left')
        joined_df = joined_df.drop('iso_currency_temporary_column')
        return joined_df
    else:
        join_condition = [
            F.col(iso_currency) == F.col(FX_TBL.QUOTE_CURRENCY_CODE)
        ]
        return df.join(fx_rates, join_condition, 'left')


def _calculate_amount_gbp(df: DataFrame, columns_to_calculate: List[str], output_column_names: List[str],
                          iso_currency: str) -> DataFrame:
    """
    Calculates the GBP values for the input_column_list values based on the mid_price column and adds it as a new column

    :param df: Joined Dataframe
    :param columns_to_calculate: List of columns to calculate
    :param output_column_names: List of new column names
    :param iso_currency: currency code
    :return: Dataframe with new calculated columns
    """
    cols_and_names = zip(output_column_names, columns_to_calculate)

    return reduce(
        lambda acc_df, values: acc_df.withColumn(
            values[0],
            F.when(F.col(iso_currency) == GBP, F.col(values[1])).otherwise(F.col(values[1]) / F.col(FX_TBL.MID_PRICE))
        ),
        cols_and_names,
        df
    )


def join_submission_table_with_fxrates(df: DataFrame, fxrates: DataFrame, iso_currency: str, edm_output_column: str,
                                       edm_exists_output_column: str, input_columns: List[str],
                                       output_columns: List[str]) -> DataFrame:
    """
    Joins the submission dataframe with the fx rates, calculates the corresponding GBP amounts and adds new columns.
    :param df: Submission Dataframe
    :param fxrates: FX Rates Dataframe
    :param iso_currency: Input ISO Currency column to use as joining key
    :param edm_output_column: EDM Output column
    :param edm_exists_output_column: EDM Exists Output Column
    :param input_columns: List of columns to calculate
    :param output_columns: List of the names for the columns to be calculated
    :return: Submission dataframe with FX enrichment columns
    """

    output_df = _join_dataframes(df, fxrates, iso_currency)
    output_df = _calculate_amount_gbp(output_df, input_columns, output_columns, iso_currency)

    condition = F.when(F.col(FX_TBL.MID_PRICE).isNull(), F.lit(False)).otherwise(F.lit(True))
    output_df = output_df.withColumn(edm_exists_output_column, condition)
    output_df = output_df.withColumnRenamed(FX_TBL.MID_PRICE, edm_output_column)

    output_df = output_df.select(df.columns + [edm_output_column, edm_exists_output_column] + output_columns)

    return output_df
