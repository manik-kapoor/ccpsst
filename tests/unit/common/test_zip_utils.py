import os
import unittest
import zipfile

from app.common.utils import zip_utils
from etl_framework.common.utils.util_functions import check_zip_file_integrity
import app.common.data_access.utils_zip as cut

_my_path = os.path.abspath(os.path.dirname(__file__))


class TestUtilFunctions(unittest.TestCase):

    def test_get_source_zip_file_should_return_zipfile_object(self):
        path = os.path.join(_my_path, 'resources/test_zip.zip')
        actual = zip_utils.get_source_zip_file(path)
        self.assertTrue(isinstance(actual, zipfile.ZipFile))

    def test_is_file_in_zip_should_return_true_if_zip_contains_file(self):
        path = os.path.join(_my_path, 'resources/test_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.xml')
        self.assertTrue(actual)

    def test_is_file_in_zip_should_return_true_if_zip_contains_file_on_specific_path(self):
        path = os.path.join(_my_path, 'resources/test_path_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.xml', 'ShreddedFiles')
        self.assertTrue(actual)

    def test_is_file_in_zip_should_return_false_if_zip_misses_file_on_specific_path(self):
        path = os.path.join(_my_path, 'resources/test_path_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.manifest', 'ShreddedFiles')
        self.assertFalse(actual)

    def test_is_file_in_zip_should_return_false_if_zip_has_no_file(self):
        path = os.path.join(_my_path, 'resources/test_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.txt')
        self.assertFalse(actual)

    def test_is_files_in_zip_should_return_true_if_zip_has_both_files(self):
        path = os.path.join(_my_path, 'resources/zip_with_xml_and_manifest.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual_manifest = zip_utils.is_file_in_zip(zip_file,'.manifest')
        actual_xml = zip_utils.is_file_in_zip(zip_file, '.xml')
        self.assertTrue(actual_manifest)
        self.assertTrue(actual_xml)

    def test_is_files_in_zip_should_return_false_if_zip_misses_one_file(self):
        path = os.path.join(_my_path, 'resources/zip_without_manifest.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.manifest', '.xml')
        self.assertFalse(actual)

    def test_is_files_in_zip_should_return_false_if_zip_misses_file(self):
        path = os.path.join(_my_path, 'resources/test_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.is_file_in_zip(zip_file, '.manifest', '.txt')
        self.assertFalse(actual)

    def test_get_manifest_file_name_from_zip_file(self):
        path = os.path.join(_my_path, 'resources/zip_with_manifest.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.get_file_name_from_zip_file(zip_file)
        expected = 'test_manifest.manifest'
        self.assertEquals(expected, actual)

    def test_get_contents_from_file_inside_zip_should_return_contents_as_atring(self):
        path = os.path.join(_my_path, 'resources/expected_value_zip.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        actual = zip_utils.get_contents_from_file_inside_zip(zip_file=zip_file, extension='.txt')
        expected = 'expected value'
        self.assertEquals(expected, actual)

    def test_get_file_path_from_folder_in_zip_should_return_the_corresponding_file_path(self):
        path = os.path.join(_my_path, 'resources/CMECE.zip')
        zip_file = zip_utils.get_source_zip_file(path)
        folder = "ShreddedFiles"
        extension = "xml"
        actual = zip_utils.get_file_path_from_folder_in_zip(zip_file, folder, extension)
        expected = "ShreddedFiles/new_submission_data.xml"
        self.assertEquals(expected, actual)

    def test_check_zip_file_integrity_should_return_true(self):
        path = os.path.abspath(os.path.dirname(__file__))

        file_path = os.path.join(path, 'resources/file.zip')

        result = check_zip_file_integrity(file_path)

        self.assertTrue(result)

    def test_extract_zip_to_destination_path(self):

        file_path = os.path.join(_my_path, "resources/file.zip")

        output_path = os.path.join(_my_path, "resources/")

        cut.extract_zip_to_destination_path(zip_file_path=file_path,
                                            file_to_extract='SPV_1000001857_2018-09-04_11-17-14.manifest',
                                            destination_path=output_path)

        self.assertTrue(os.path.exists(output_path + 'SPV_1000001857_2018-09-04_11-17-14.manifest'))

    def test_is_zip_file_healthy_given_corrupt_zip_should_return_false(self):
        path = os.path.join(_my_path, "resources/corrupted_file.zip")

        result = cut.is_zip_file_healthy(path)

        self.assertFalse(result)

    def test_is_zip_file_healthy_given_good_zip_should_return_true(self):
        path = os.path.join(_my_path, "resources/expected_value_zip.zip")

        result = cut.is_zip_file_healthy(path)

        self.assertTrue(result)

    def test_is_manifest_file_in_zip_given_zip_file_without_manifest_should_return_false(self):
        path = os.path.join(_my_path, "resources/test.zip")

        zip_file = zipfile.ZipFile(path)

        result = cut.is_file_in_zip(zip_file)

        self.assertFalse(result)

    def test_is_manifest_file_in_zip_given_zip_file_with_manifest_should_return_true(self):
        path = os.path.join(_my_path, "resources/zip_with_manifest.zip")

        zip_file = zipfile.ZipFile(path)

        result = cut.is_file_in_zip(zip_file)

        self.assertTrue(result)

    def test_get_manifest_file_name_from_zip_file_given_zip_file_with_manifest_should_return_file_name(self):
        path = os.path.join(_my_path, "resources/zip_with_manifest.zip")

        zip_file = zipfile.ZipFile(path)

        result = cut.get_manifest_file_name_from_zip_file(zip_file)

        expected = "test_manifest.manifest"

        self.assertEqual(expected, result)

    def test_is_more_than_one_child_zip_given_zip_file_with_two_child_zip_should_return_empty_string(self):
        zip_file_path = os.path.join(_my_path, "resources/test_zip_file_with_two_child_zip.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        result = cut.get_child_zip_file_path(zip_file)

        expected = ""

        self.assertEqual(expected, result)

    def test_is_more_than_one_child_zip_given_zip_file_with_child_zip_should_return_path(self):
        zip_file_path = os.path.join(_my_path, "resources/test_zip_file_with_child_zip.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        result = cut.get_child_zip_file_path(zip_file)

        expected = "child/child.zip"

        self.assertEqual(expected, result)

    def test_get_child_file_zip_inside_zip_file_given_parent_zip_file_path_and_child_zip_path_should_return_child_zip_file(
            self):
        zip_file_path = os.path.join(_my_path, "resources/test_zip_file_with_child_zip.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        child_zip_file_path = cut.get_child_zip_file_path(zip_file)

        result = cut.get_child_zip_file_inside_zip_file(zip_file, child_zip_file_path)

        expected = "child.txt"

        self.assertEqual(expected, result.namelist()[0])

    def test_write_file_from_child_zip_to_destination_given_child_zip_file_should_write_file_to_destination(self):
        zip_file_path = os.path.join(_my_path, "resources/test_zip_file_with_child_zip.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        child_zip_file_path = cut.get_child_zip_file_path(zip_file)

        child_zip_file = cut.get_child_zip_file_inside_zip_file(zip_file, child_zip_file_path)

        destination_path = os.path.join(_my_path, "resources/destination/")

        file_name = "file_extracted_from_child_zip.txt"

        extension = "txt"

        cut.write_file_contents_from_child_zip_to_destination(child_zip_file, file_name, extension,
                                                              destination_path)

        result_file_path = os.path.join(destination_path, file_name)

        result = os.path.exists(result_file_path)

        result_file_contents = open(result_file_path, "r").read()

        expected_file_contents = "Child file"

        self.assertTrue(result)

        self.assertEqual(expected_file_contents, result_file_contents)

    def test_write_file_from_zip_to_destination_given_zip_file_should_write_xml_file_to_destination(self):
        zip_file_path = os.path.join(_my_path, "resources/test.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        my_path = os.path.abspath(os.path.dirname(__file__))

        destination_path = os.path.join(my_path, "../resources/destination/")

        file_name = "xml_file_extracted_from_zip.xml"

        path_inside_zip = "files/test.xml"

        result_file_path = os.path.join(destination_path, file_name)

        cut.extract_file_contents_from_zip_to_destination(
            zip_file,
            path_inside_zip,
            result_file_path)

        result = os.path.exists(result_file_path)

        self.assertTrue(result)

    def test_get_file_path_from_folder_in_zip_given_zip_file_should_return_xml_path_inside_folder(self):
        zip_file_path = os.path.join(_my_path, "resources/test.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        folder = "files"

        extension = "xml"

        result = cut.get_file_path_from_folder_in_zip(zip_file, folder, extension)

        expected = "files/test.xml"

        self.assertEqual(expected, result)

    def test_get_file_path_from_folder_in_zip_given_zip_file_with_uppercase_xml_file_extension_should_return_xml_path_inside_folder(
            self):
        zip_file_path = os.path.join(_my_path, "resources/test_with_uppercase_xml.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        folder = "files"

        extension = "xml"

        result = cut.get_file_path_from_folder_in_zip(zip_file, folder, extension)

        expected = "files/test.XML"

        self.assertEqual(expected, result)

    def test_change_file_extension_given_file_name_should_change_extension_to_xml(self):
        extension = "xml"

        file_name = "test.zip"

        result = cut.change_file_extension(file_name, extension)

        expected = "test.xml"

        self.assertEqual(expected, result)

    def test_close_zip_file_given_closed_zip_file_should_return_error(self):
        zip_file_path = os.path.join(_my_path, "resources/test.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        zip_file.open("test.txt", "r")

        cut.close_zip_file(zip_file)

        self.assertRaises(RuntimeError, zip_file.open, "test.txt", "r")

    def test_get_source_file_given_path_should_return_zip_file(self):
        zip_file_path = os.path.join(_my_path, "resources/test.zip")

        zip_file = cut.get_source_zip_file(zip_file_path)

        test_text = zip_file.open("test.txt", "r")

        result = test_text.read()

        expected = "test file"

        self.assertEqual(expected, result)

    def test_get_file_path_from_folder_in_zip_given_review_and_evaluation_zip_file_should_return_xml_path_inside_folder(
            self):
        zip_file_path = os.path.join(_my_path, "resources/zip_without_manifest.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        folder = ""

        extension = "xml"

        result = cut.get_file_path_from_folder_in_zip(zip_file, folder, extension)

        expected = "file.xml"

        self.assertEqual(expected, result)

    def test_extract_file_contents_from_zip_to_destination_given_review_and_evaluation_zip_file_should_write_xml_file_to_destination(
            self):
        zip_file_path = os.path.join(_my_path, "resources/zip_without_manifest.zip")

        zip_file = zipfile.ZipFile(zip_file_path)

        destination_path = os.path.join(_my_path, "resources/destination/")

        file_name = "file.xml"

        path_inside_zip = "file.xml"

        cut.extract_file_contents_from_zip_to_destination(zip_file=zip_file,
                                                          destination_path=destination_path,
                                                          path_inside_zip=path_inside_zip)

        result_file_path = os.path.join(destination_path, file_name)

        result = os.path.exists(result_file_path)

        self.assertTrue(result)



if __name__ == '__main__':
    unittest.main()
