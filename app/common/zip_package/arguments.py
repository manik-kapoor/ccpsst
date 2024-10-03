from optparse import OptionParser, OptionValueError


def get_options(args):
    parser = OptionParser(usage="""
    usage: program.py
        --environment env
        --target-dir target-dir
        --zip-filename
    """)

    parser.add_option(
        "-e", "--environment",
        dest="environment",
        help="Target environment to deploy",
        type="string"
    )

    parser.add_option(
        "-t", "--target-dir",
        dest="target_dir",
        help="The target directory of the zip file",
        type="string"
    )

    parser.add_option(
        "-z", "--zip-filename",
        dest="zip_filename",
        help="The name of the zip file",
        type="string"
    )

    (options, args) = parser.parse_args(args=args)

    required = [
        options.environment,
        options.target_dir,
        options.zip_filename
    ]

    if any([r is None for r in required]):
        msg = "Missing required arguments"
        raise OptionValueError(msg)

    return options
