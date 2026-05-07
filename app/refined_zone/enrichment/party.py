from typing import Any, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as r


def join_reporting_header(df: DataFrame, party: DataFrame) -> DataFrame:
    """
    Joins the reporting header table with the party EDM data.

    :param df: Reporting Header dataframe
    :param party: Party dataframe

    :return: Dataframe with additional CCP name column
    """
    party = party.select(p.FULL_NAME, p.LEI, p.FILE_DATE)

    condition = [
        F.col(r.CCP_LEI) == F.col(p.LEI)
    ]

    df = df.join(party, condition, 'left').select(*df.columns, party[p.FULL_NAME].alias(r.EDM_CCP_NAME))

    return df


def join_submission_table(df: DataFrame, party: DataFrame, submission_table_refined: Any, input_column_name: str,
                          output_full_name: str, output_parent_name: str, credit: bool = False,
                          credit_output_column: Optional[str] = None) -> DataFrame:
    """
    Joins the party table with the submission table filtered by the input file name. Two new columns are added:
    'edm_entity_fullname', which is the result of the first left join and 'edm_ultimateparent_name' which is uses
    the ultimate parent column value to find the corresponding parent name.


    :param df: Submission table dataframe
    :param party: Party dataframe
    :param submission_table_refined: Submission table
    :param input_column_name: Input column for join
    :param output_full_name: EDM Full Name output column name
    :param output_parent_name:EDM Parent Name output column name
    :param credit: False if it's a liquidity dataset, true for credit
    :param credit_output_column: Output extra column name for credit dataset
    :return: Dataframe with enriched party columns
    """
    tmp = 'tmp_'
    src_cols = df.columns

    src = df.alias("src")
    entity_party = party.alias("entity_party")

    condition_1 = [
        F.col(f"src.{input_column_name}") == F.col(f"entity_party.{p.LEI}")
    ]

    if credit:
        if credit_output_column is None:
            raise ValueError("credit_output_column is required when credit=True")

        filtered_df = src.join(entity_party, condition_1, 'left').select(
            [F.col(f"src.{c}") for c in src_cols] + [
                F.col(f"entity_party.{p.FULL_NAME}").alias(output_full_name),
                F.col(f"entity_party.{p.FILE_DATE}").alias(tmp + p.FILE_DATE),
                F.col(f"entity_party.{p.IS_ULTIMATELY_CONSOLIDATED_BY}").alias(tmp + p.IS_ULTIMATELY_CONSOLIDATED_BY),
                F.col(f"entity_party.{p.LEGAL_JURISDICTION}").alias(credit_output_column)
            ]
        )

        parent_party = party.alias("parent_party")
        condition_2 = [
            F.col(tmp + p.IS_ULTIMATELY_CONSOLIDATED_BY) == F.col(f"parent_party.{p.LEI}"),
            F.col(tmp + p.FILE_DATE) == F.col(f"parent_party.{p.FILE_DATE}")
        ]
        party_output_columns = [
            output_full_name,
            F.col(f"parent_party.{p.FULL_NAME}").alias(output_parent_name),
            credit_output_column
        ]
        df = filtered_df.join(parent_party, condition_2, 'left').select(src_cols + party_output_columns)
    else:

        filtered_df = src.join(entity_party, condition_1, 'left').select(
            [F.col(f"src.{c}") for c in src_cols] + [
                F.col(f"entity_party.{p.FULL_NAME}").alias(output_full_name),
                F.col(f"entity_party.{p.FILE_DATE}").alias(tmp + p.FILE_DATE),
                F.col(f"entity_party.{p.IS_ULTIMATELY_CONSOLIDATED_BY}").alias(tmp + p.IS_ULTIMATELY_CONSOLIDATED_BY)
            ]
        )

        parent_party = party.alias("parent_party")
        condition_2 = [
            F.col(tmp + p.IS_ULTIMATELY_CONSOLIDATED_BY) == F.col(f"parent_party.{p.LEI}"),
            F.col(tmp + p.FILE_DATE) == F.col(f"parent_party.{p.FILE_DATE}")
        ]
        party_output_columns = [output_full_name, F.col(f"parent_party.{p.FULL_NAME}").alias(output_parent_name)]

        df = filtered_df.join(parent_party, condition_2, 'left').select(src_cols + party_output_columns)

    return df
