from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

import etl_framework.common.utils.utils_collections as c_u_t


class TestUtilsPaths(EtlFrameworkSparkTestCase):
    def test_first_or_default_returns_the_first_match(self):
        is_odd = lambda x: x % 2 == 1
        iterable = xrange(5)

        result = c_u_t.first_or_default(is_odd, iterable, -1)

        self.assertEqual(1, result, "first match should be 1")

    def test_first_or_default_returns_the_default_if_no_match(self):
        is_greater_than_ten = lambda x: x > 10
        iterable = xrange(5)

        result = c_u_t.first_or_default(is_greater_than_ten, iterable, -1)

        self.assertEqual(-1, result)

    def test_combine_elements_by_key_single(self):
        d = {'2018-10-10': 'date', 'cme': 'file_type'}

        actual = c_u_t.combine_elements_by_key(d)
        expected = {'date': ['2018-10-10'], 'file_type': ['cme']}

        self.assertEqual(actual, expected)

    def test_combine_elements_by_key_multiple(self):
        d = {'2018-10-10': 'date', 'cme': 'file_type', '2018-10-11': 'date'}

        actual = c_u_t.combine_elements_by_key(d)
        expected = {'date': ['2018-10-10', '2018-10-11'], 'file_type': ['cme']}

        self.assertEqual(actual, expected)

    def test_order_by_key(self):
        xs = {'date': ['2018-10-10', '2018-10-11'], 'file_type': ['cme']}
        ys = ['file_type', 'date']

        actual = c_u_t.order_by_key(xs, ys)
        expected = [('file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]

        self.assertEqual(actual, expected)

    def test_cartesian_product(self):
        xs = [('file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]

        actual = c_u_t.cartesian_product_over_dictionary(xs)
        expected = [(('file_type', 'cme'), ('date', '2018-10-10')), (('file_type', 'cme'), ('date', '2018-10-11'))]

        self.assertEqual(actual, expected)

    def test_not_duplicated_dictionary_values_valid(self):
        """
        Run method and validate that True is returned when checking a non-duplicate set.
        """

        param = {'id': 'id', 'name': 'name'}
        actual = c_u_t.not_duplicated_dictionary_values(param=param)

        self.assertTrue(actual)

    def test_not_duplicated_dictionary_values_invalid(self):
        """
        Run method and validate that False is returned when checking a duplicate set.
        """

        param = {'id': 'id', 'name': 'id'}
        actual = c_u_t.not_duplicated_dictionary_values(param=param)

        self.assertFalse(actual)

    def test_is_part_of_valid_perfect_match(self):
        """
         Check that equal lists return True
        """

        xs = ['a', 'b']
        ys = ['a', 'b']

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertTrue(actual)

    def test_is_part_of_valid_ys_has_more_elements(self):
        """
         Check that lists where ys has more values return True
        """

        xs = ['a', 'b']
        ys = ['a', 'b', 'c']

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertTrue(actual)

    def test_is_part_of_valid_xs_has_duplicates(self):
        """
         Check that lists where xs has duplicated records that exist in ys return True
        """

        xs = ['a', 'b', 'b', 'b', 'a', 'b']
        ys = ['a', 'b']

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertTrue(actual)

    def test_is_part_of_invalid_xs_has_more_elements(self):
        """
         Check that when xs has values that don't exist in ys False is returned
        """

        xs = ['a', 'b', 'c']
        ys = ['a', 'b']

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertFalse(actual)

    def test_is_part_of_invalid_xs_empty(self):
        """
         Check that False is returned when xs is empty
        """

        xs = []
        ys = ['a', 'b']

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertFalse(actual)

    def test_is_part_of_invalid_ys_empty(self):
        """
         Check that False is returned when ys is empty
        """

        xs = ['a', 'b']
        ys = []

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertFalse(actual)

    def test_is_part_of_invalid_both_empty(self):
        """
         Check that False is returned when xs and ys are empty
        """

        xs = []
        ys = []

        actual = c_u_t.check_if_subset_of_list(xs=xs, ys=ys)

        self.assertFalse(actual)

    def test_has_element_dictionary_key_invalid_value(self):
        """
        Run method and validate that False is returned when checking an invalid element for a dictionary.
        """

        actual = c_u_t.has_element_dictionary_key(dictionary={"c": "a"}, element="a")

        self.assertFalse(actual)

    def test_has_element_dictionary_key_invalid_empty_element(self):
        """
        Run method and validate that False is returned when checking an empty element for a dictionary.
        """

        actual = c_u_t.has_element_dictionary_key(dictionary={"c": "a"}, element="")

        self.assertFalse(actual)

    def test_has_element_dictionary_key_invalid_empty_dictionary(self):
        """
        Run method and validate that False is returned when checking an element for an empty dictionary.
        """

        actual = c_u_t.has_element_dictionary_key(dictionary={}, element="a")

        self.assertFalse(actual)

    def test_has_element_dictionary_key_invalid_valid(self):
        """
        Run method and validate that True is returned when checking an valid element for a dictionary.
        """

        actual = c_u_t.has_element_dictionary_key(dictionary={"a": "b"}, element="a")

        self.assertTrue(actual)
