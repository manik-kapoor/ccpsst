import datetime

# import the utils_paths module as the "code-under-test" ("cut" for short)
import etl_framework.common.utils.utils_datetime as cut

from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase


class TestUtilsDateTime(EtlFrameworkSparkTestCase):

    def test_get_quarter_from_date_given_datetime_object_with_the_month_of_march_should_return_correct_quarter(self):
        date_string = "2018-03-30"
        date_format = "%Y-%m-%d"
        date = datetime.datetime.strptime(date_string, date_format)
        actual = cut.get_quarter_from_date(date=date)
        expected = 1
        self.assertEquals(expected, actual)

    def test_get_quarter_from_date_given_datetime_object_with_the_month_of_june_should_return_correct_quarter(self):
        date_string = "2018-06-30"
        date_format = "%Y-%m-%d"
        date = datetime.datetime.strptime(date_string, date_format)
        actual = cut.get_quarter_from_date(date=date)
        expected = 2
        self.assertEquals(expected, actual)

    def test_get_quarter_from_date_given_datetime_object_with_the_month_of_august_should_return_correct_quarter(self):
        date_string = "2018-09-30"
        date_format = "%Y-%m-%d"
        date = datetime.datetime.strptime(date_string, date_format)
        actual = cut.get_quarter_from_date(date=date)
        expected = 3
        self.assertEquals(expected, actual)

    def test_get_quarter_from_date_given_datetime_object_with_the_month_of_october_should_return_correct_quarter(self):
        date_string = "2018-10-30"
        date_format = "%Y-%m-%d"
        date = datetime.datetime.strptime(date_string, date_format)
        actual = cut.get_quarter_from_date(date=date)
        expected = 4
        self.assertEquals(expected, actual)


    def test_parse_date_range_single_date(self):
        start = '2018-01-01'
        actual = cut.parse_date_list(start)
        expected = ['2018-01-01']
        self.assertListEqual(actual, expected)

    def test_parse_date_range_start_and_end_date(self):
        start = '2018-03-28'
        end = '2018-04-02'
        actual = cut.parse_date_list(start, end)
        expected = ['2018-03-28', '2018-03-29', '2018-03-30', '2018-03-31', '2018-04-01', '2018-04-02']
        self.assertListEqual(actual, expected)

    def test_parse_date_range_list_single_element(self):
        lst = '2018-01-01'
        actual = cut.parse_date_list(lst=lst)
        expected = ['2018-01-01']
        self.assertListEqual(actual, expected)

    def test_parse_date_range_list_multiple_elements(self):
        lst = '2018-01-01,2018-01-04,2018-02-04'
        actual = cut.parse_date_list(lst=lst)
        expected = ['2018-01-01', '2018-01-04', '2018-02-04']
        self.assertListEqual(actual, expected)

    def test_parse_date_range_arguments_precedence(self):
        start = '2017-01-01'
        end = '2017-02-01'
        lst = '2018-01-01,2018-01-04,2018-02-04'
        actual = cut.parse_date_list(start, end, lst)
        expected = ['2018-01-01', '2018-01-04', '2018-02-04']
        self.assertListEqual(actual, expected)

    def test_parse_date_range_invalid_domain(self):
        start = '2017-01-02'
        end = '2017-01-01'
        self.assertRaises(ValueError, cut.parse_date_list, start=start, end=end)

    def test_parse_date_lag_days(self):
        actual = cut.parse_date_list(default_lag='5')
        expected = [(datetime.datetime.today() - datetime.timedelta(days=5)).strftime('%Y-%m-%d')]
        self.assertListEqual(actual, expected)

    def test_parse_date_list_when_missing_inputs(self):
        self.assertRaises(ValueError, cut.parse_date_list)

    def test_parse_date_list_when_invalid_date_format_provided(self):
        self.assertRaises(ValueError, cut.parse_date_list, start="10/01/1993", end="11/01/1993")

    def test_date_expansion_given_zero_arg(self):
        """
        Given a list of dates we should be able to get an 'expanded' version
        Each date is expanded backwards and forwards 'n' days
        A sorted list is returned with the unique dates
        """
        dates = ['2018-01-01']
        expected = ['2018-01-01']
        actual = cut.expand_dates_range(dates_list=dates, number_of_days=0)
        self.assertListEqual(expected, actual)

    def test_date_expansion_given_two_arg(self):
        """
        Given a list of dates we should be able to get an 'expanded' version
        Each date is expanded backwards and forwards 'n' days
        A sorted list is returned with the unique dates
        """
        dates = ['2018-01-01']
        expected = ['2017-12-30', '2017-12-31', '2018-01-01', '2018-01-02', '2018-01-03']
        actual = cut.expand_dates_range(dates_list=dates, number_of_days=2)
        self.assertListEqual(expected, actual)

    def test_date_expansion_given_two_dates_in_list(self):
        """
        Given a list of dates we should be able to get an 'expanded' version
        Each date is expanded backwards and forwards 'n' days
        A sorted list is returned with the unique dates
        """
        dates = ['2018-01-01', '2018-01-02']
        expected = ['2017-12-30', '2017-12-31', '2018-01-01', '2018-01-02', '2018-01-03', '2018-01-04']
        actual = cut.expand_dates_range(dates_list=dates, number_of_days=2)
        self.assertListEqual(expected, actual)

    def test_date_expansion_given_two_dates_and_large_n_days(self):
        """
        Given a list of dates we should be able to get an 'expanded' version
        Each date is expanded backwards and forwards 'n' days
        A sorted list is returned with the unique dates
        """
        dates = ['2018-01-15', '2018-01-22']
        expected = [
            '2018-01-12', '2018-01-13', '2018-01-14',
            '2018-01-15', '2018-01-16', '2018-01-17', '2018-01-18',
            '2018-01-19', '2018-01-20', '2018-01-21',
            '2018-01-22', '2018-01-23', '2018-01-24', '2018-01-25'
        ]
        actual = cut.expand_dates_range(dates_list=dates, number_of_days=3)
        self.assertListEqual(expected, actual)

    def test_date_expansion_given_empty_dates_list(self):
        """
        Given a list of dates we should be able to get an 'expanded' version
        Each date is expanded backwards and forwards 'n' days
        A sorted list is returned with the unique dates
        """
        self.assertListEqual([],
                             cut.expand_dates_range(dates_list=[],
                                                    number_of_days=10))


    def test_convert_date_string_to_different_string_format(self):
        date = datetime.datetime.strptime('01-01-2020', '%d-%m-%Y')
        expected = '01/01/2020'
        actual = cut.convert_datetime_to_string(date, new_format='%d/%m/%Y')
        self.assertEquals(expected, actual)

    def test_convert_date_string_to_different_string_format_should_return_new_format(self):
        date = datetime.datetime.strptime('2020/01/01', '%Y/%m/%d')
        expected = '2020-01-01 00:00:00'
        actual = cut.convert_datetime_to_string(date)
        self.assertEquals(expected, actual)
