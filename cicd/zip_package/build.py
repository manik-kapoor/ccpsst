import os
import logging

from cicd.zip_package.fs import copyfile
from cicd.zip_package.fs import zipdir
from cicd.zip_package.fs import copydir

logger = logging.getLogger(__name__)


def run(target_directory, include, arguments):
    logger.info("Starting Stage: 'Build'")

    cwd = os.getcwd()
    logger.info("Building from '%s'" % cwd)

    environment_directory = os.path.join(target_directory, arguments.environment)

    #  Exclude environment specific file types.
    ignore = ['metastore_db', '*.pyc', '*.pyo', '*.pyd', '*$py.class', '*.so', '*.egg', '*.log']

    for path in include:
        if os.path.isdir(path):
            copydir(os.path.join(cwd, path), os.path.join(environment_directory), ignore)
        else:
            copyfile(os.path.join(cwd, path), os.path.join(environment_directory))

    # zip dependencies
    logger.info("Packaging dependencies")

    zip_file = os.path.join(target_directory, arguments.zip_filename)
    zipdir(target_directory, environment_directory, zip_file)

    logger.info("Ending Stage: 'Build'")

