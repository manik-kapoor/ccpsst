import os
import zipfile
import logging

log = logging.getLogger('CCPSST - Data Access - FileSystem')


def file_exists(f):
    """
    Validates that a file exists either within a zip file or locally
    """

    def wrapper(*args, **kwargs):
        try:
            if kwargs['file_path'] in zipfile.ZipFile(kwargs['package_path'], "r").namelist():
                return f(*args, **kwargs)
        except IOError:
            if os.path.isfile(os.path.join(kwargs['package_path'], kwargs['file_path'])):
                return f(*args, **kwargs)
            else:
                log.error("File does not exist in path [" + kwargs['package_path'] + "/" + kwargs['file_path'] + "]")
                raise IOError

        return f(*args, **kwargs)

    return wrapper


@file_exists
def open_file(package_path, file_path):
    """
    Opens a file connection to either a zip file or a local file.

    :param package_path: Path to zip file when running in the cluster
    :param file_path: Path location to open
    :return: Opened file
    """
    try:
        def _enter(self):
            return self

        def _exit(self, *args):
            self.fileobj.close()

        zipfile.ZipExtFile.__enter__ = _enter
        zipfile.ZipExtFile.__exit__ = _exit

        zp = zipfile.ZipFile(package_path, "r")
        return zp.open(file_path)
    except IOError:
        return open(os.path.join(package_path, file_path), "r")
