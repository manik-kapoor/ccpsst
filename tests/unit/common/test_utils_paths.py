import os
# import the utils_paths module as the "code-under-test" ("cut" for short)
from multiprocessing.pool import ThreadPool
import etl_framework.common.data_access.utils_paths as cut
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

_my_path = os.path.abspath(os.path.dirname(__file__))


class TestUtilsPaths(EtlFrameworkSparkTestCase):
    @classmethod
    def setUp(cls):
        my_path = os.path.abspath(os.path.dirname(__file__))
        folder = os.path.join(my_path, "resources/destination")
        if not os.path.exists(folder):
            os.makedirs(folder)
        cls.remove_files(folder)

    @classmethod
    def tearDown(cls):
        my_path = os.path.abspath(os.path.dirname(__file__))
        folder = os.path.join(my_path, "resources/destination")
        cls.remove_files(folder)

    @classmethod
    # From https://stackoverflow.com/a/185941
    def remove_files(cls, folder):
        for the_file in os.listdir(folder):
            file_path = os.path.join(folder, the_file)
            try:
                if os.path.isfile(file_path):
                    os.unlink(file_path)
            except Exception as e:
                print(e)

    def test_get_file_basename_given_empty_path_should_return_empty_string(self):
        path = ""

        result = cut.get_file_basename(path)

        expected = ""

        self.assertEqual(expected, result)

    def test_get_file_basename_given_path_should_return_just_the_basename(self):
        path = "/user/test/test_file.txt"

        result = cut.get_file_basename(path)

        expected = "test_file.txt"

        self.assertEqual(expected, result)

    def test_get_file_basename_given_hdfs_path_should_return_just_the_basename(self):
        path = "hdfs://user/test/test_file.txt"

        result = cut.get_file_basename(path)

        expected = "test_file.txt"

        self.assertEqual(expected, result)

    def test_delete_local_directory_given_non_existing_path_should_return_none(self):
        path = os.path.join(_my_path, "resources/non_existing_directory")

        result = cut.delete_local_directory(path)

        expected = None

        self.assertEqual(expected, result)

    def test_delete_local_directory_given_existing_path_should_delete_directory(self):
        path = os.path.join(_my_path, "resources/existing_directory")

        os.mkdir(path)

        cut.delete_local_directory(path)

        self.assertFalse(os.path.exists(path))

    def test_is_file_extension_zip_given_file_name_with_xml_extension_should_return_false(self):
        file_name = "test.xml"

        result = cut.check_file_extension(file_name)

        self.assertFalse(result)

    def test_is_file_extension_zip_given_file_name_with_zip_extension_should_return_true(self):
        file_name = "test.zip"

        result = cut.check_file_extension(file_name)

        self.assertTrue(result)

    def test_change_file_extension_given_file_name_should_change_extension_to_xml(self):
        extension = "xml"

        file_name = "test.zip"

        result = cut.change_file_extension(file_name, extension)

        expected = "test.xml"

        self.assertEqual(expected, result)

    def test_get_file_name_without_extension_given_path_should_return_path_without_extension(self):
        path = "/user/test/file.test.txt"

        result = cut.get_file_name_without_extension(path)

        expected = "/user/test/file.test"

        self.assertEqual(expected, result)

    def test_get_file_basename_given_path_should_return_basename(self):
        my_test_path = os.path.abspath(os.path.dirname(__file__))

        path = os.path.join(my_test_path, "test.zip")

        result = cut.get_file_basename(path)

        expected = "test.zip"

        self.assertEqual(expected, result)

    def test_copy_file_given_non_existing_input_file_should_return_false(self):
        actual = cut.copy_file_locally(
            input_file="resources/non_existing_file.txt",
            destination_directory="resources/non_existing_directory")

        self.assertFalse(actual)

    def test_copy_file_given_existing_input_file_should_return_true(self):
        destination_directory = os.path.join(_my_path, "resources/existing_directory/")

        actual = cut.copy_file_locally(
            input_file=os.path.join(_my_path, "resources/test.json"),
            destination_directory=destination_directory)

        cut.delete_local_directory(path=destination_directory)

        self.assertTrue(actual)

    def test_get_file_contents_given_non_existing_file_should_return_none(self):
        actual = cut.get_file_contents(path="resources/non_existing_file.txt")

        expected = None

        self.assertEqual(expected, actual)

    def test_get_file_contents_given_existing_file_should_return_its_contents(self):
        actual = cut.get_file_contents(path=os.path.join(_my_path, "resources/test.json"))

        expected = '{"testInt": 1, "testString": "test"}'

        self.assertEqual(expected, actual)

    def test_load_json_config_given_valid_path_should_return_valid_config_object(self):
        path = os.path.join(_my_path, "resources/test.json")
        result = cut.load_json(path)
        expected = {"testInt": 1, "testString": "test"}
        self.assertEqual(expected, result)

    def test_open_json_file_with_correct_file_path_should_open_file(self):
        path = os.path.join(_my_path, "resources/test.json")
        result = cut.get_file_contents(path)
        expected = '{"testInt": 1, "testString": "test"}'
        self.assertEqual(expected, result)

    def test_open_json_file_with_incorrect_file_path_should_return_none(self):
        path = os.path.join(_my_path, "")
        actual = cut.get_file_contents(path=path)
        expected = None
        self.assertEquals(expected, actual)

    def test_get_current_size_given_valid_file_path_should_return_file_size(self):
        path = os.path.join(_my_path, "resources/file.txt")

        expected = os.stat(path).st_size

        result = cut.get_current_size(path)

        self.assertEqual(expected, result)

    @staticmethod
    def fake_file_download(path):
        import time

        with open(path, "a+") as f:
            f.write("Fake file download.")

            time.sleep(5)

            f.write("Fake file download.")

    def test_is_file_downloaded_given_incomplete_file_should_wait(self):
        path = os.path.join(_my_path, "resources/destination/test.txt")

        thread_pool = ThreadPool(processes=2)

        thread_pool.apply(self.fake_file_download, (path,))

        result = thread_pool.apply(cut.is_file_downloaded, (path,))

        self.assertTrue(result)
