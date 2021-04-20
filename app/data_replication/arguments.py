from optparse import OptionParser
from optparse import OptionValueError


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app_name"
        "--logs-hdfs-path logs_hdfs_path"
        "--sender-email sender_email"
        "--recipient-email recipient_email"
        "--environment environment"
        "--log-level log_level"
        "--gov-database gov_database"
        "--mil-table-name mil_table_name"
        "--cz-database cz_database"
        "--local-log-path"
        "--ccp-lei"
        "--reference"
        "--version"
        "--dataset"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="ccpsst_etl_pipeline"
    )

    parser.add_option(
        "--logs-hdfs-path",
        dest="logs_hdfs_path",
        help="The HDFS destination path to the yarn log files",
        type="string"
    )

    parser.add_option(
        "--sender-email",
        dest="sender_email",
        help="The sender email address",
        type="string",
        default=str(None)
    )

    parser.add_option(
        "--recipient-email",
        dest="recipient_email",
        help="The recipient email address",
        type="string",
        default=str(None)
    )

    parser.add_option(
        "--environment",
        dest="environment",
        help="The environment where the application is running (dev, sys,...)",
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
        "--gov-database",
        dest="gov_database",
        help="The Governance Data Database",
        type="string"
    )

    parser.add_option(
        "--mil-table-name",
        dest="mil_table_name",
        help="The Master Ingestion Log table name",
        type="string"
    )

    parser.add_option(
        "--cz-database",
        dest="cz_database",
        help="The FX Rates table name",
        type="string"
    )

    parser.add_option(
        "--local-log-path",
        dest="local_log_path",
        help="The path to the local log path to be created",
        type="string",
        default="."
    )

    parser.add_option(
        "--ccp-lei",
        dest="ccp_lei",
        help="The CCP LEI",
        type="string"
    )

    parser.add_option(
        "--reference",
        dest="reference",
        help="The CCP Reference",
        type="string"
    )

    parser.add_option(
        "--version",
        dest="version",
        help="The CCP version",
        type="string"
    )

    parser.add_option(
        "--dataset",
        dest="dataset",
        help="The CCP SST dataset name",
        type="string"
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.environment,
        options.cz_database,
        options.gov_database,
        options.mil_table_name,
        options.logs_hdfs_path,
        options.ccp_lei,
        options.version,
        options.reference,
        options.dataset
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
