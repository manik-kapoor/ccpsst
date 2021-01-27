from optparse import OptionParser
from optparse import OptionValueError


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app_name"
        "--xml-hdfs-path xml_hdfs_path"
        "--logs-hdfs-path logs_hdfs_path"
        "--manifest-hdfs-path manifest_hdfs_path"
        "--sender-email sender_email"
        "--recipient-email recipient_email"
        "--ingestion-id ingestion_id"
        "--environment environment"
        "--sz-database sz_database"
        "--rz-database rz_database"
        "--mosr-database mosr_database"
        "--party-table party_table"
        "--log-level log_level"
        "--ref-database ref_database"
        "--mil-table-name mil_table_name"
        "--country-table country_table"
        "--currency-table currency_table"
        "--fx-rates-table fx_rates_table"
        "--ccp-database ccp_database"
        "--ccp-table ccp_table"
        "--cz-database cz_database"
        "--local-log-path"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="ccpsst_etl_pipeline"
    )

    parser.add_option(
        "--input-file-name",
        dest="input_file_name",
        help="Name of input zip file",
        type="string"
    )

    parser.add_option(
        "--xml-hdfs-path",
        dest="xml_hdfs_path",
        help="The HDFS destination path to the XML file",
        type="string"
    )

    parser.add_option(
        "--logs-hdfs-path",
        dest="logs_hdfs_path",
        help="The HDFS destination path to the yarn log files",
        type="string"
    )

    parser.add_option(
        "--manifest-hdfs-path",
        dest="manifest_hdfs_path",
        help="The HDFS destination path to the Manifest file",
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
        "--ingestion-id",
        dest="ingestion_id",
        help="The Bedrock ingestion id",
        type="string"
    )

    parser.add_option(
        "--environment",
        dest="environment",
        help="The environment where the application is running (dev, sys,...)",
        type="string"
    )

    parser.add_option(
        "--sz-database",
        dest="sz_database",
        help="The Structured Zone database",
        type="string"
    )

    parser.add_option(
        "--rz-database",
        dest="rz_database",
        help="The Refined Zone database",
        type="string"
    )

    parser.add_option(
        "--mosr-database",
        dest="mosr_database",
        help="The EDM database",
        type="string"
    )

    parser.add_option(
        "--party-table",
        dest="party_table",
        help="The EDM Party table",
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
        "--ref-database",
        dest="ref_database",
        help="The Reference Data Database",
        type="string"
    )

    parser.add_option(
        "--mil-table-name",
        dest="mil_table_name",
        help="The Master Ingestion Log table name",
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
        "--fx-rates-table",
        dest="fx_rates_table",
        help="The FX Rates table name",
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
        "--ccp-database",
        dest="ccp_database",
        help="The CCP Database name",
        type="string"
    )

    parser.add_option(
        "--ccp-table",
        dest="ccp_table",
        help="The CCP Table name name",
        type="string"
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.input_file_name,
        options.xml_hdfs_path,
        options.logs_hdfs_path,
        options.manifest_hdfs_path,
        options.ingestion_id,
        options.environment,
        options.sz_database,
        options.mosr_database,
        options.rz_database,
        options.party_table,
        options.ref_database,
        options.mil_table_name,
        options.country_table,
        options.currency_table,
        options.fx_rates_table,
        options.cz_database,
        options.ccp_database,
        options.ccp_table
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
