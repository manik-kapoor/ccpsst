# import the utils_paths module as the "code-under-test" ("cut" for short)
import app.common.data_access.utils_hdfs as c_u_t
import subprocess
import os
from app.common.utils.shell_interface import execute_terminal_command
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

hdfs_target_path = '/tmp/yarnlogs'
file_name = 'yarnlog.txt'


class TestUtilsPaths(EtlFrameworkSparkTestCase):

    def test_root_is_a_valid_path(self):
        result = c_u_t.is_hdfs_file_path_valid("/")

        self.assertTrue(result, "'/' should be a valid directory")

    def test_for_non_existent_directory(self):
        result = c_u_t.is_hdfs_file_path_valid("/this_should_not_exist")

        self.assertTrue(result, "'/this_should_not_exist' should not exist")

    def test_for_non_existent_file(self):
        # if you put a file called this in your home hdfs folder, you deserve to
        # have your tests fail
        result = c_u_t.is_hdfs_file_exists("__this_file_should_not_exist__")

        self.assertFalse(result, "file should not exist")

    def test_for_existing_file(self):
        test_folder = "test_utils_hdfs"
        test_file = "test_file.txt"

        test_file_path = test_folder + "/" + test_file
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", "-p", test_folder])
        execute_terminal_command(
            commands=["hdfs", "dfs", "-touchz", test_file_path])

        try:
            result = c_u_t.is_hdfs_file_exists(test_file_path)
        finally:
            execute_terminal_command(
                commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])

        self.assertTrue(result, "file should exist")

    def test_can_create_new_file(self):

        test_folder = "test_utils_hdfs"

        test_file = "test_file.txt"

        test_file_path = test_folder + "/" + test_file

        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])

        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", "-p", test_folder])

        try:
            result = execute_terminal_command(
                commands=["hdfs", "dfs", "-touchz", test_file_path])
        finally:
            execute_terminal_command(
                commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", test_folder])

        self.assertTrue(result, "should have created " + test_file_path)

    def test_copy_logs_to_hdfs(self):
        # arrange
        c_u_t.copy_yarn_logs_to_hdfs('application_1572528559237_88799', hdfs_target_path, file_name)
        actual = subprocess.call("hdfs dfs -test -f  {0}/{1}".format(hdfs_target_path, file_name), shell=True)
        expected = 0

        # assert
        self.assertEqual(expected, actual)

    def setUp(self):
        if 0 != subprocess.call('hdfs dfs -test -d {0}'.format(hdfs_target_path), shell=True):
            subprocess.call('hdfs dfs -mkdir -p {0}'.format(hdfs_target_path), shell=True)

    def tearDown(self):
        if 0 == subprocess.call('hdfs dfs -test -d {0}'.format(hdfs_target_path), shell=True):
            subprocess.call('hdfs dfs -rm -r -f {0}'.format(hdfs_target_path), shell=True)
        if os.path.isfile(file_name):
            os.remove(file_name)
