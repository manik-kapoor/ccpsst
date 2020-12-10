import logging
import sys

from pyspark.sql import functions as F

from app.common.constants.constants import HIVE_APPEND
from app.common.constants.logging_constants import ZoneHeaders
from app.common.data_access.utils_hive import get_table_name, write_dataframe_to_hive_table
from app.common.data_access.utils_hive import get_table_partitions
from app.common.data_access.utils_hive import read_dataframe_from_hive_table
from app.common.utils.context import initialize_hive_warehouse_session
from app.common.utils.error_handler import exit_with_notification
from app.common.utils.master_ingestion_log import MilStageStatus, MilStageName, MilStageMessage
from app.common.utils.master_ingestion_log_utils import get_master_ingestion_log, update_mil
from app.common.utils.util_functions import extract_ccp_identity_from_filename
from app.common.utils.util_functions import is_email_valid
from app.common.utils.utils_spark import is_dataframe_non_empty, reorder_columns_according_to_table
from app.constants.messages import EmailMessage as msg
from app.refined_zone import reporting_header_table, submission_tables
from app.refined_zone.arguments import get_options
from app.refined_zone.constants.error_message import ExceptionMessage as MSG
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.manager import TableManager
from app.refined_zone.tables.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.fxrates import FXRates as f
from app.refined_zone.tables.party import PartyTable as p
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as tbl
from app.refined_zone.validations import check_dataframe_count

log = logging.getLogger('Execution')


def describe_environments(args):
    log.info(ZoneHeaders.REFINED_ZONE)
    log.info("app_name:                                                 %s" % args.app_name)
    log.info("sz_database:                                              %s" % args.sz_database)
    log.info("rz_database:                                              %s" % args.rz_database)
    log.info("mosr_database:                                            %s" % args.mosr_database)
    log.info("ref_database:                                             %s" % args.ref_database)
    log.info("mil_table_name:                                           %s" % args.mil_table_name)
    log.info("party_table:                                              %s" % args.party_table)
    log.info("fx_rates_table:                                           %s" % args.fx_rates_table)
    log.info("country_table:                                            %s" % args.country_table)
    log.info("currency_table:                                           %s" % args.currency_table)
    log.info("input_file_name:                                          %s" % args.input_file_name)
    log.info("sender_email:                                             %s" % args.sender_email)
    log.info("recipient_email:                                          %s" % args.recipient_email)


def _load_reference_tables(hive_context, database, tables, reporting_period_start_date):
    """
    Loads the reference data tables (party, currency codes, ...) with a subset of columns needed for the analysis
    and returns a list with all the dataframes filtered by the the reporting period start that the reporting header
    contains
    """
    log.info('Loading reference data')

    ref_columns = [
        [p.FULL_NAME, p.ULTIMATE_PARENT, p.LEI, p.LOADTIME_TIMESTAMP, p.EDM_PARTY_IDENTIFIER],
        [count_codes.LOADTIME_TIMESTAMP, count_codes.ISO_3_DIGIT_CODE],
        [curr_codes.CURRENCY_CODE, curr_codes.LOADTIME_TIMESTAMP],
        [f.DATA_PROVIDER, f.BASE_CURRENCY_CODE, f.PRICE_DATE, f.QUOTE_CURRENCY_CODE, f.MID_PRICE, f.LOADTIME_TIMESTAMP]
    ]

    reference_tables = [
        read_dataframe_from_hive_table(hc=hive_context, database_name=database, table_name=table,
                                       columns=subset).filter(
            F.to_date(p.LOADTIME_TIMESTAMP) == reporting_period_start_date[0])
        for table, subset in zip(tables, ref_columns)
    ]

    return reference_tables


def run_refined(hc, sz_database, rz_database, mosr_database, ref_database, mil_table_name, party, country, currency,
                fx_rates, input_file_name, sender_email, recipient_email, send):
    """
    ETL process for each of the submission tables and the reporting header table.

    The pipeline will enrich the data available in the Structured Zone filtered by input_file_name by joining
    with the EDM Party, Currency codes, Country codes and FX Rates data.

    Some of the tables will also be joined with the Table B (clearing member accounts) data.

    The pipeline should be interrupted when there is a mismatch between the number of rows of the structured zone tables
    and the corresponding dataframe after all the transformations.
    """
    log.info('Starting Refined Zone ETL Pipeline')
    log.info("Checking if MIL table has suceess entry for structured zone.")
    mil_df = get_master_ingestion_log(hc, ref_database, mil_table_name, input_file_name, MilStageName.REFINED,
                                      MilStageName.STRUCTURED, sender_email, recipient_email, send)

    try:
        manager = TableManager()

        reporting_header = manager.get_table_instance(
            RefinedTable(hc, sz_database, rz_database, reporting_header_table))
        rh_df = reporting_header.extract()

        log.info('Filtering reporting header data frame by filename')
        rh_df = rh_df.filter(F.col(tbl.FILE_NAME) == input_file_name)

        reporting_period_start_date = rh_df.select(F.col(tbl.REPORTING_PERIOD_START)).first()
        log.info("Reporting period start date: " + str(reporting_period_start_date))

        reference_tables = [party, country, currency, fx_rates, ]
        party, country, currency, fx_rates, = _load_reference_tables(hc, mosr_database, reference_tables,
                                                                     reporting_period_start_date)

        log.info("Number of records of Party dataframe: " + str(party.count()))
        log.info("Number of records of Country Codes dataframe: " + str(country.count()))
        log.info("Number of records of Currency Codes dataframe: " + str(currency.count()))
        log.info("Number of records of FX Rates dataframe: " + str(fx_rates.count()))

        rh_df_rz = reporting_header.transform(rh_df, party)
        check_dataframe_count(hc, rh_df, rh_df_rz, reporting_header.table, mil_df, ref_database, mil_table_name,
                              sender_email, recipient_email, input_file_name, send)
        rh_df_rz = reorder_columns_according_to_table(hc, rh_df_rz, get_table_name(rz_database, reporting_header_table))
        dfs = {reporting_header.table: (rh_df_rz, reporting_header)}
        ccp_from_filename_dict = extract_ccp_identity_from_filename(input_file_name)

        for table in submission_tables:
            instance = manager.get_table_instance(RefinedTable(hc, sz_database, rz_database, table))
            log.info('Starting ETL process for table ' + instance.table)
            df = instance.extract(read_cached_version=True)
            #df = instance.extract()
            log.info('Structured zone table has been read ' + instance.table)
            df = df.filter((F.col(tbl.CCP_LEI) == ccp_from_filename_dict['CCP_LEI']) &
                           (F.col(tbl.REFERENCE) == ccp_from_filename_dict['REFERENCE']) &
                           (F.col(tbl.VERSION) == ccp_from_filename_dict['VERSION']))

            df.cache()
            if is_dataframe_non_empty(df):
                df_rz = instance.transform(df, rh_df_rz, party_df=party, currency_codes_df=currency,
                                           country_codes_df=country,
                                           dfs=dfs, fx_rates_df=fx_rates)
                check_dataframe_count(hc, df, df_rz, instance.table, mil_df, ref_database, mil_table_name, sender_email,
                                      recipient_email, input_file_name, send)
                df_rz = reorder_columns_according_to_table(hc, df_rz, get_table_name(rz_database, table),
                                                           fail_on_schema=False)
                dfs[instance.table] = (df_rz, instance)
            else:
                log.info(MSG.SKIP_TABLE_REFINED + instance.table)

        for df, instance in dfs.values():
            instance.load(df, get_table_partitions(hc, rz_database, instance.table), cache_df=True)

        mil_df = update_mil(mil_df, MilStageName.REFINED, MilStageMessage.HIVE_SUCCESS, MilStageStatus.SUCCESS)

        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Refined zone success entry has inserted in Master Ingestion Log")
        log.info('Finished Refined Zone pipeline')

    except Exception as e:
        raise
        log.error(MilStageName.REFINED + msg.INGESTION_FAILED + str(e))
        mil_df = update_mil(mil_df, MilStageName.REFINED, MilStageMessage.HIVE_FAILURE, MilStageStatus.FAILURE)
        write_dataframe_to_hive_table(mil_df, ref_database, mil_table_name, HIVE_APPEND,
                                      partitions=get_table_partitions(hc, ref_database, mil_table_name))
        log.info("Refined zone failure entry has inserted in Master Ingestion Log, exiting the process")
        exit_with_notification(MilStageName.REFINED + msg.INGESTION_FAILED, sender_email, recipient_email,
                               input_file_name, send)


if __name__ == '__main__':
    arguments = get_options(sys.argv)
    describe_environments(arguments)
    hc = initialize_hive_warehouse_session(arguments.app_name)

    run_refined(
        hc=hc,
        sz_database=arguments.sz_database,
        rz_database=arguments.rz_database,
        mosr_database=arguments.mosr_database,
        ref_database=arguments.ref_database,
        mil_table_name=arguments.mil_table_name,
        party=arguments.party_table,
        country=arguments.country_table,
        currency=arguments.currency_table,
        fx_rates=arguments.fx_rates_table,
        input_file_name=arguments.input_file_name,
        sender_email=arguments.sender_email,
        recipient_email=arguments.recipient_email,
        send=is_email_valid([arguments.sender_email, arguments.recipient_email])
    )

    sys.exit()
