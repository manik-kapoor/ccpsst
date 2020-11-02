from optparse import OptionParser
from optparse import OptionValueError


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app-name"
        "--structured-database structured-database"
        "--dq-database dq-database"
        "--log-level log-level"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="initialise-database"
    )
    parser.add_option(
        "--structured-database",
        dest="structured_database",
        help="The database containing the structured data",
        type="string"
    )
    parser.add_option(
        "--dq-database",
        dest="dq_database",
        help="The database containing the data quality framework data",
        type="string"
    )
    parser.add_option(
        "--log-level",
        dest="log_level",
        help="The pyspark logging level to use for database initialisation",
        type="string"
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.structured_database, options.dq_database
    ]

    if any([r is None for r in required]):
        msg = "Missing required arguments"
        raise OptionValueError(msg)

    return options
