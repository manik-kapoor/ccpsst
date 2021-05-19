import logging
from optparse import OptionParser
from optparse import OptionValueError

log = logging.getLogger('CCPSST - Consume Zone - Argument Parser')


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app_name"
        "--rz-database rz_database"
        "--cz-database cz_database"
        "--ref-database ref_database"
        "--mil-table-name mil_table_name"
        "--input-file-name input_file_name"
        "--sender-email sender_email"
        "--recipient-email sender_email"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="ccpsst_consume_zone_pipeline"
    )

    parser.add_option(
        "--rz-database",
        dest="rz_database",
        help="The refined zone database",
        type="string"
    )

    parser.add_option(
        "--cz-database",
        dest="cz_database",
        help="The Consume Zone database",
        type="string"
    )

    parser.add_option(
        "--ref-database",
        dest="ref_database",
        help="The Reference database",
        type="string"
    )

    parser.add_option(
        "--mil-table-name",
        dest="mil_table_name",
        help="The Master Ingestion Log table",
        type="string"
    )

    parser.add_option(
        "--input-file-name",
        dest="input_file_name",
        help="The input data file name",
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
        options.rz_database,
        options.cz_database,
        options.ref_database,
        options.mil_table_name,
        options.input_file_name
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
