import unittest
import os
import shutil

from etl_framework.common.utils import util_functions


class TestXMLParser(unittest.TestCase):

    def test_is_valid_email_should_return_false_for_invalid_domain(self):
        email = 'test@test.co.uk'
        self.assertFalse(util_functions.is_email_valid([email]))

    def test_is_valid_email_should_return_true_for_valid_email(self):
        email = 'test@bankofengland.co.uk'
        self.assertTrue(util_functions.is_email_valid([email]))

    def test_is_valid_email_should_return_false_when_list_contains_invalid_email(self):
        email_list = ['test.1@bankofengland.co.uk', 'test.2@test.co.uk']
        self.assertFalse(util_functions.is_email_valid(email_list))

    def test_extract_integer_from_number_in_string_format(self):
        expected = 2
        actual = util_functions.extract_integer_from_number_in_string_format('2.5')
        self.assertEquals(expected, actual)

    def test_file_writing_to_disk(self):
        content = ['some content', 'new content']
        file_name = "unit_test_file.txt"
        stored_file_path = util_functions.write_data_to_text_file(content, file_name)

        # Check whether the file is created or not
        self.assertEquals(True, os.path.isfile(stored_file_path))

        expected = os.linesep.join(content) + os.linesep
        actual = open(stored_file_path).read()

        # Check whether the content are same or not
        self.assertEquals(expected, actual)

    def setUp(self):
        pass

    def tearDown(self):
        if os.path.isfile(os.path.basename('unit_test_file.txt')):
            os.remove(os.path.basename('unit_test_file.txt'))


if __name__ == '__main__':
    unittest.main()
