import logging
import re
from typing import List, Optional, Tuple, cast

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.constants.messages import EmailMessage as MSG
from etl_framework.common.data_access.utils_hive import get_table_name, write_dataframe_to_hive_table, \
    get_table_partitions, read_dataframe_from_hive_table, read_dataframe_from_hive_table_via_sql_get_nearest_partition
from etl_framework.common.utils.master_ingestion_log import MilStageStatus, MilStageName, MilStageMessage
from etl_framework.common.utils.utils_spark import is_dataframe_non_empty, reorder_columns_according_to_table, \
    is_dataframe_empty
from pyspark.sql import functions as F
from pyspark.sql import DataFrame

from app.common.constants.constants import LQ_DATASET_NAME, CR_DATASET_NAME, REFINED_ZONE
from app.common.constants.regex_constants import CCP_NAME_REGEX
from app.common.utils.ccpsst_email_builder import exit_with_ccpsst_notification
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.constants.messages import ExceptionMessage as MSSG
from app.refined_zone import reporting_header_table_lq, reporting_header_table_cr, credit_tables, liquidity_tables
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.manager import TableManager
from app.refined_zone.tables.enrichment.ccp import CCPTable as CCP
from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.enrichment.fxrates import FXRates as f
from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as tbl
from app.refined_zone.validations import check_dataframe_count

log = logging.getLogger('Execution')


def _keep_latest_partition(df: DataFrame, partition_column: str) -> DataFrame:
    """
    Keeps only the latest available partition value in a reference dataframe.

    The nearest-partition loader is expected to return a single effective partition, but some runtime stacks may
    return rows from multiple historical partitions. Narrowing to the latest returned partition keeps downstream joins
    at the intended cardinality.
    """
    if is_dataframe_empty(df):
        return df

    latest_partition_row = df.select(F.max(F.col(partition_column)).alias('latest_partition')).first()
    if latest_partition_row is None or latest_partition_row['latest_partition'] is None:
        return df

    latest_partition = latest_partition_row['latest_partition']
    return df.filter(F.col(partition_column) == latest_partition)


def _load_reference_tables(hive_context, database, tables: List[str], reporting_period_start_date: str) -> List[DataFrame]:
    """
    Loads the reference data tables (party, currency codes, ...) with a subset of columns needed for the analysis
    and returns a list with all the dataframes filtered by the reporting period start that the reporting header
    contains
    """
    log.info('Loading reference data')
    log.info("Reporting start date is - " + reporting_period_start_date)

    ref_columns = [
        [p.FULL_NAME, p.IS_ULTIMATELY_CONSOLIDATED_BY, p.LEI, p.FILE_DATE, p.LEGAL_JURISDICTION],
        [count_codes.FILE_DATE, count_codes.ISO_3_DIGIT_CODE],
        [curr_codes.CURRENCY_CODE, curr_codes.FILE_DATE],
        [f.DATA_PROVIDER, f.BASE_CURRENCY_CODE, f.PRICE_DATE, f.QUOTE_CURRENCY_CODE, f.MID_PRICE]
    ]

    ref_columns_filters = [
        "%s='%s'" % (p.FILE_DATE, reporting_period_start_date),
        "%s='%s'" % (count_codes.FILE_DATE, reporting_period_start_date),
        "%s='%s'" % (curr_codes.FILE_DATE, reporting_period_start_date),
        "%s='%s'" % (f.PRICE_DATE, reporting_period_start_date)]

    reference_tables: List[DataFrame] = []
    for table, subset, predicate in zip(tables, ref_columns, ref_columns_filters):
        log.info("Get data from " + table + " for date (or as close as possible): " + reporting_period_start_date)
        df = read_dataframe_from_hive_table_via_sql_get_nearest_partition(
            hws=hive_context, database=database, table=table, predicate=predicate, columns=subset)
        reference_tables.append(cast(DataFrame, df))

    return reference_tables


def _load_ccp(hws, database: str, table: str, reporting_header_data) -> DataFrame:
    """
    Loads the CCP Dataframe and filters it by the reporting header data (CCP Name and Reporting Period End)
    :param hws: HiveWarehouseSession
    :param database: CCP Database Name
    :param table: CCP Table Name
    :param reporting_header_data: Reporting Header dictionary
    :return: CCP Dataframe
    """
    xml_file_name = reporting_header_data[tbl.FILE_NAME]
    regex_ccp_name = re.findall(CCP_NAME_REGEX, xml_file_name)
    ccp_name = "".join(regex_ccp_name)
    reporting_period_start = reporting_header_data[tbl.REPORTING_PERIOD_START]
    log.info('Loading ccp data filtered by CCP ' + str(ccp_name) + ' and reporting date ' + str(reporting_period_start))

    columns = [CCP.CCP, CCP.LEIID, CCP.REPORTINGDATE, CCP.CREDITQUALITY]
    ccp_df = read_dataframe_from_hive_table(hws, database, table, columns)
    ccp_df = ccp_df.where((ccp_df[CCP.CCP] == ccp_name) & (ccp_df[CCP.REPORTINGDATE] == reporting_period_start))
    return ccp_df


def run_refined(hc, sz_database, rz_database, mosr_database, ref_database, mil_table_name, party, country, currency,
                fx_rates, input_file_name, sender_email, recipient_email, ccp_database, ccp_table, send, environment,
                zip_file_name):
    """
    ETL process for each of the submission tables and the reporting header table.

    The pipeline will enrich the data available in the Structured Zone filtered by input_file_name by joining
    with the EDM Party, Currency codes, Country codes and FX Rates data.

    Some of the tables will also be joined with the Table B (clearing member accounts) data.

    The pipeline should be interrupted when there is a mismatch between the number of rows of the structured zone tables
    and the corresponding dataframe after all the transformations.
    """
    log.info('Starting Refined Zone ETL Pipeline')
    log.info("Checking if MIL table has success entry for structured zone.")
    mil_df = get_master_ingestion_log(hc, ref_database, mil_table_name, input_file_name, MilStageName.REFINED,
                                      MilStageName.STRUCTURED, sender_email, recipient_email, send, zip_file_name,
                                      environment)
    try:
        ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)
        dataset = ccp_from_filename_dict['DATASET_NAME']
        reporting_header_table = reporting_header_table_lq if dataset == LQ_DATASET_NAME else reporting_header_table_cr
        manager = TableManager()

        reporting_header = manager.get_table_instance(
            RefinedTable(hc, sz_database, rz_database, reporting_header_table))
        rh_df = reporting_header.extract(read_cached_version=True)

        log.info('Filtering reporting header data frame by filename')
        rh_df = rh_df.filter(F.col(tbl.FILE_NAME) == input_file_name)
        log.info("Input file name is - " + input_file_name)

        log.info("Is DF empty - " + str(is_dataframe_empty(rh_df)))

        reporting_header_data = rh_df.first()
        log.info("Reporting period start date: " + str(reporting_header_data[tbl.REPORTING_PERIOD_START]))

        reference_tables = [party, country, currency, fx_rates, ]
        party, country, currency, fx_rates, = _load_reference_tables(
            hc, mosr_database, reference_tables, str(reporting_header_data[tbl.REPORTING_PERIOD_START]))
        fx_rates = _keep_latest_partition(fx_rates, f.PRICE_DATE).dropDuplicates([
            f.DATA_PROVIDER,
            f.BASE_CURRENCY_CODE,
            f.PRICE_DATE,
            f.QUOTE_CURRENCY_CODE
        ])

        log.info("Extracting unique country codes for country table")
        country = country.drop(count_codes.FILE_DATE).distinct()
        log.info("Extracting unique currency codes for currency table")
        currency = currency.drop(curr_codes.FILE_DATE).distinct()

        log.info("Number of records of Party dataframe: " + str(party.count()))
        log.info("Number of records of Country Codes dataframe: " + str(country.count()))
        log.info("Number of records of Currency Codes dataframe: " + str(currency.count()))
        log.info("Number of records of FX Rates dataframe: " + str(fx_rates.count()))

        rh_df_rz = reporting_header.transform(rh_df, party)
        check_dataframe_count(hc, rh_df, rh_df_rz, reporting_header.table, mil_df, ref_database, mil_table_name,
                              sender_email, recipient_email, input_file_name, send, environment, dataset, zip_file_name)
        rh_df_rz = reorder_columns_according_to_table(hc, rh_df_rz, get_table_name(rz_database, reporting_header_table))

        dfs = {reporting_header.table: (rh_df_rz, reporting_header)}

        ccp, submission_tables = _get_tables_for_dataset(hc, ccp_database, ccp_table, dataset, reporting_header_data)

        for table in submission_tables:
            instance = manager.get_table_instance(RefinedTable(hc, sz_database, rz_database, table))
            log.info('Starting ETL process for table ' + instance.table)
            df = instance.extract(read_cached_version=True)

            if is_dataframe_non_empty(df):
                df = df.filter((F.col(tbl.CCP_LEI) == ccp_from_filename_dict['CCP_LEI']) &
                               (F.col(tbl.REFERENCE) == ccp_from_filename_dict['REFERENCE']) &
                               (F.col(tbl.VERSION) == ccp_from_filename_dict['VERSION']))

                df.cache()
                df_rz = instance.transform(df=df, rh_df=rh_df_rz, party_df=party, currency_codes_df=currency,
                                           country_codes_df=country, dfs=dfs, fx_rates_df=fx_rates, ccp_df=ccp)
                check_dataframe_count(hc, df, df_rz, instance.table, mil_df, ref_database, mil_table_name, sender_email,
                                      recipient_email, input_file_name, send, environment, dataset, zip_file_name)
                df_rz = reorder_columns_according_to_table(hc, df_rz, get_table_name(rz_database, table),
                                                           fail_on_schema=False)
                dfs[instance.table] = (df_rz, instance)
            else:
                log.info("caching empty table cached_{0}_{1}".format(rz_database, table))
                df.cache().createOrReplaceTempView("cached_{0}_{1}".format(rz_database, table))
                log.info(MSSG.SKIP_TABLE_REFINED + instance.table)

        for df, instance in dfs.values():
            log.info('Writing on table ' + instance.table)
            instance.load(df, get_table_partitions(hc, rz_database, instance.table), cache_df=True)

        mil_df = update_mil(mil_df, MilStageName.REFINED, MilStageMessage.HIVE_SUCCESS, MilStageStatus.SUCCESS)

        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Refined zone success entry has inserted in Master Ingestion Log")
        log.info('Finished Refined Zone pipeline')

    except Exception as e:
        log.error(MilStageName.REFINED + MSG.INGESTION_FAILED + str(e))
        mil_df = update_mil(mil_df, MilStageName.REFINED, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Refined zone failure entry has inserted in Master Ingestion Log, exiting the process")
        exit_with_ccpsst_notification(
            message=MilStageName.REFINED + MSG.INGESTION_FAILED,
            sender=sender_email, recipient=recipient_email, env=environment,
            dataset_name=dataset, stage=REFINED_ZONE, zip_file_name=zip_file_name,
            xml_file_name=input_file_name, send_email=send
        )


def _get_tables_for_dataset(hws, ccp_database: str, ccp_table: str, dataset: str,
                            reporting_header_data) -> Tuple[Optional[DataFrame], List[str]]:
    """
    Returns the corresponding subset of tables to run the refined zone based on the dataset name (Liquidity/Credit).
    If the dataset is credit, then it will also load the ccp data necessary for the enrichment of the credit dataset.

    :param hws: HiveWarehouseSession object
    :param ccp_database: CCP Database name
    :param ccp_table: CCP Table name
    :param dataset: Dataset name
    :param reporting_header_data: Reporting header data dictionary
    :return: ccp dataframe or none and submission tables list
    """
    if dataset == CR_DATASET_NAME:
        ccp = _load_ccp(hws, ccp_database, ccp_table, reporting_header_data)
        submission_tables = credit_tables
        log.info("Number of records of CCP dataframe: " + str(ccp.count()))
    else:
        ccp = None
        submission_tables = liquidity_tables
    return ccp, submission_tables
