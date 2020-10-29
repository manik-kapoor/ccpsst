import datetime
import unittest

from app.common.utils import formatters


class TestUtilsFunctions(unittest.TestCase):

    def test_convert_date_string_to_different_string_format(self):
        date = datetime.datetime.strptime('01-01-2020', '%d-%m-%Y')
        expected = '01/01/2020'
        actual = formatters.convert_datetime_to_string(date, new_format='%d/%m/%Y')
        self.assertEquals(expected, actual)

    def test_convert_date_string_to_different_string_format_should_return_new_format(self):
        date = datetime.datetime.strptime('2020/01/01', '%Y/%m/%d')
        expected = '2020-01-01 00:00:00'
        actual = formatters.convert_datetime_to_string(date)
        self.assertEquals(expected, actual)


if __name__ == '__main__':
    unittest.main()
