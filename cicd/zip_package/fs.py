import os
import logging
import shutil
import contextlib

from zipfile import ZipFile, ZIP_DEFLATED

logger = logging.getLogger(__name__)


def createdir(base, dir=''):
    if dir:
        logger.info("Creating '%s' directory in '%s'" % (dir, os.path.join(base, dir)))
    else:
        logger.info("Creating '%s' directory" % (base))

    dirpath = os.path.join(base, dir)

    if os.path.exists(dirpath):
        shutil.rmtree(dirpath, ignore_errors=True)

    if not os.path.exists(dirpath):
        os.makedirs(dirpath)

    return dirpath


def zipdir(target_directory, environment_directory, zip_file):
    logger.info("Zipping '%s' to '%s.zip'" % (target_directory, zip_file))

    with contextlib.closing(ZipFile("{0}.{1}".format(zip_file, "zip"), "w", ZIP_DEFLATED, allowZip64=True)) as zf:
        for root, _, filenames in os.walk(environment_directory):
            for name in filenames:

                filename = os.path.join(root, name)
                normal_path = os.path.normpath(filename)
                relative_path = os.path.relpath(normal_path, environment_directory)
                zf.write(filename, relative_path)


def copydir(src, dest, ignore=None):
    logger.info("Copying '%s' to '%s'" % (src, dest))

    if not ignore:
        ignore = []

    logger.debug("Ignoring patterns: '%s'" % ignore)

    shutil.copytree(
        src=src,
        dst=os.path.join(dest, os.path.basename(src)),
        ignore=shutil.ignore_patterns(*ignore)
    )


def copyfile(src, dest):
    logger.info("Copying '%s' to '%s'" % (src, dest))
    if not os.path.exists(dest):
        os.makedirs(dest)
    shutil.copy2(src, dest)
