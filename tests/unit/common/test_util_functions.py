import unittest

from app.common.utils import util_functions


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


if __name__ == '__main__':
    unittest.main()
