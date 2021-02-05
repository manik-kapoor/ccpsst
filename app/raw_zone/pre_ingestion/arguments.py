import logging
from optparse import OptionParser
from optparse import OptionValueError


def get_options(args):
    logging.info('Getting arguments')
    """
    Zip file ingestion
    """
    usage = """
        python %prog
            --input-file input_file
            --json-config json_config
            --xml-output-path xml_output_path
            --xml-hdfs-path xml_hdfs_path
            --manifest-output-path manifest_output_path
            --manifest-hdfs-path manifest_hdfs_path
            --sender-email sender_email
            --recipient-email recipient_email
            --log-location log_location
        """
    parser = OptionParser(usage=usage)

    parser.add_option(
        '--input-file', '-i',
        dest='input_file',
        help='Zip file path',
        type='string'
    )

    parser.add_option(
        '--json-config', '-j',
        dest='json_config',
        help='JSON Config file',
        type='string'
    )

    parser.add_option(
        '--xml-output-path', '-x',
        dest='xml_output_path',
        help='Path to extract the XML file to',
        type='string'
    )

    parser.add_option(
        '--xml-hdfs-path',
        dest='xml_hdfs_path',
        help='HDFS Path to send the XML file to',
        type='string'
    )

    parser.add_option(
        '--manifest-output-path', '-m',
        dest='manifest_output_path',
        help='Path to extract the XML file to',
        type='string'
    )

    parser.add_option(
        '--manifest-hdfs-path',
        dest='manifest_hdfs_path',
        help='HDFS Path to send the Manifest file to',
        type='string'
    )

    parser.add_option(
        '--recipient-email', '-r',
        dest='recipient_email',
        help='Email to receive notifications',
        type='string'
    )

    parser.add_option(
        '--sender-email', '-s',
        dest='sender_email',
        help='Email to send notifications',
        type='string'
    )

    parser.add_option(
        '--log-location', '-l',
        dest='log_location',
        help='Location for the log file to be created',
        type='string'
    )

    parser.add_option(
        '--env', '-e',
        dest='environment',
        help='The environment where the pre-ingestion script is running',
        type='string'
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.input_file,
        options.json_config,
        options.xml_output_path,
        options.xml_hdfs_path,
        options.manifest_output_path,
        options.manifest_hdfs_path,
        options.log_location,
        options.environment
    ]

    if any([r is None for r in required]):
        msg = "Missing required app"
        raise OptionValueError(msg)
    else:
        return options
