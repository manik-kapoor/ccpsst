import logging
from optparse import OptionParser
from optparse import OptionValueError

log = logging.getLogger('CCPSST - Structured Zone - Argument Parser')


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--app-name app_name"
        "--target-database target_database"
        "--ref-database ref_database"
        "--party-table party_table"
        "--input-file-path input_file_path"
        "--input-file-name input_file_name"
        "--ingestion-id ingestion_id"
        "--manifest-file-path manifest_file_path"
        "--environment-name environment-name"
        "--sender-email sender_email"
        "--recipient-email recipient_email"
    )

    parser.add_option(
        "--app-name",
        dest="app_name",
        help="Name of the spark application",
        type="string",
        default="manifest-file-ingestion"
    )
    parser.add_option(
        "--target-database",
        dest="target_database",
        help="The database containing the manifest file ingestion table",
        type="string"
    )

    parser.add_option(
        "--ref-database",
        dest="ref_database",
        help="Name of the Reference Data Database",
        type="string"
    )

    parser.add_option(
        "--party-table",
        dest="party_table",
        help="Name of the Party Table",
        type="string"
    )

    parser.add_option(
        "--input-file-path",
        dest="input_file_path",
        help="The path to the file to be ingested",
        type="string"
    )
    parser.add_option(
        "--input-file-name",
        dest="input_file_name",
        help="The name of the file to be ingested",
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
        "--ingestion-id",
        dest="ingestion_id",
        help="The Workflow instance id",
        type="string"
    )

    parser.add_option(
        "--manifest-file-path",
        dest="manifest_file_path",
        help="The path to the manifest file for extra columns to ingested",
        type="string"
    )
    parser.add_option(
        '--environment-name',
        dest='environment_name',
        help='The environment (dev, sys, uat, liv), where master ingestion log data is to be updated',
        type='string'
    )
    parser.add_option(
        '--sender-email',
        dest='sender_email',
        help='The sender email address',
        type='string'
    )
    parser.add_option(
        '--recipient-email',
        dest='recipient_email',
        help='The recipient email address',
        type='string'
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.target_database,
        options.ref_database,
        options.party_table,
        options.input_file_name,
        options.input_file_path,
        options.ingestion_id,
        options.manifest_file_path,
        options.environment_name
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
