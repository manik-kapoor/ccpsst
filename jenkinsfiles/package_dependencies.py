import os
import shutil
import sys
from optparse import OptionParser
from optparse import OptionValueError


def get_options(args):
    parser = OptionParser(
        usage=
        "usage: %prog"
        "--requirements requirements"
        "--libraries_dir libraries_dir"
        "--target_dir target_dir"
    )

    parser.add_option(
        "--requirements",
        dest="requirements",
        type="string",
        default="requirements.txt",
        help="File (or files) containing the dependencies required. If more than one requirements file, "
             "then they should be comma-separated"
    )

    parser.add_option(
        "--libraries_dir",
        dest="libraries_dir",
        type="string",
        help="Path where libraries are installed"
    )

    parser.add_option(
        "--output_path",
        dest="output_path",
        help="Name of the output directory",
        type="string"
    )
    (options, args) = parser.parse_args(args=args)

    required = [
        options.requirements,
        options.libraries_dir,
        options.output_path
    ]

    if any([r is None for r in required]):
        msg = "Missing required arguments"
        raise OptionValueError(msg)

    return options


def get_dependencies_list(requirements, etl_framework_artefact='boe-datahub-etl-framework',
                          etl_framework_name='app'):
    """
    Parses the requirements files argument and returns a list with the corresponding folder names for that specific
    dependency.
    Since the ETL Framework package name do not match the source code folder name we need to add that instead
    """
    requirements = requirements.split(',')
    dict = []
    for requirement in requirements:
        with open(requirement) as f:
            for lines in f.readlines():
                dict.append(lines.strip().replace('-', '_').split("==")[0])
                if etl_framework_artefact in lines:
                    dict.append(etl_framework_name)
            f.close()
    return set(dict)


def copy_dir(src, dest, ignore=None):
    """
    Copies all the contents of a path to another.
    It can also ignore specific file types if 'ignore' is defined
    """
    if not ignore:
        ignore = []
    dst = os.path.join(dest, os.path.basename(src))
    if not os.path.exists(dst):
        shutil.copytree(src=src, dst=dst, ignore=shutil.ignore_patterns(*ignore))


if __name__ == '__main__':
    arguments = get_options(sys.argv)
    working_dir = arguments.libraries_dir
    requirements = get_dependencies_list(arguments.requirements)

    for requirement in requirements:
        dependency = os.path.join(working_dir, requirement)
        copy_dir(dependency, arguments.output_path,
                 ignore=['*.pyc', '*.pyo', '*.pyd', '*$py.class', '*.so', '*.egg']) if os.path.exists(
            dependency) else None
