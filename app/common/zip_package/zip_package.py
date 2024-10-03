import os
import sys
import logging

from app.common.zip_package.arguments import get_options
from app.common.zip_package.fs import createdir
from app.common.zip_package import build

import app

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')


if __name__ == '__main__':

    logger = logging.getLogger(__name__)

    arguments = get_options(args=sys.argv)

    createdir(arguments.target_dir)

    # Get the paths of all the dependencies.
    include = [os.path.dirname(os.path.abspath(app.__file__))]

    for i in include:
        logger.info("Including packages: '%s'" % i)

    build.run(arguments.target_dir, include, arguments)
