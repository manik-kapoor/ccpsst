import logging
from optparse import OptionParser
from optparse import OptionValueError

log = logging.getLogger('CCPSST - Refined Zone - Argument Parser')


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app_name"
        "--sz-database sz_database"
        "--rz-database rz_database"
        "--mosr-database mosr_database"
        "--ref-database ref_database"
        "--mil-table-name mil_table_name"
        "--party-table party_table"
        "--country-table country_table"
        "--currency-table currency_table"
        "--fx-rates fxrates_table"
        "--input-file-name input_file_name"
        "--sender-email sender_email"
        "--recipient-email sender_email"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="manifest-file-ingestion"
    )
    parser.add_option(
        "--sz-database",
        dest="sz_database",
        help="The structured zone database",
        type="string"
    )

    parser.add_option(
        "--rz-database",
        dest="rz_database",
        help="The refined zone database",
        type="string"
    )

    parser.add_option(
        "--mosr-database",
        dest="mosr_database",
        help="The MOSR EDM data database",
        type="string"
    )

    parser.add_option(
        "--ref-database",
        dest="ref_database",
        help="The reference data database",
        type="string"
    )

    parser.add_option(
        "--mil-table-name",
        dest="mil_table_name",
        help="The Master Ingestion Log table name",
        type="string"
    )

    parser.add_option(
        "--party-table",
        dest="party_table",
        help="The Party table name",
        type="string"
    )

    parser.add_option(
        "--country-table",
        dest="country_table",
        help="The Country table name",
        type="string"
    )

    parser.add_option(
        "--currency-table",
        dest="currency_table",
        help="The Currency table name",
        type="string"
    )

    parser.add_option(
        "--fx-rates",
        dest="fx_rates_table",
        help="The FX Rates table name",
        type="string"
    )

    parser.add_option(
        "--input-file-name",
        dest="input_file_name",
        help="The refined zone database",
        type="string"
    )

    parser.add_option(
        "--log-level",
        dest="log_level",
        help="The Spark log level",
        type="string",
        default="INFO"
    )

    parser.add_option(
        "--sender-email",
        dest="sender_email",
        help="The sender email",
        type="string"
    )

    parser.add_option(
        "--recipient-email",
        dest="recipient_email",
        help="The recipient email",
        type="string"
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.sz_database,
        options.rz_database,
        options.mosr_database,
        options.ref_database,
        options.mil_table_name,
        options.party_table,
        options.country_table,
        options.currency_table,
        options.fx_rates_table,
        options.input_file_name
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
