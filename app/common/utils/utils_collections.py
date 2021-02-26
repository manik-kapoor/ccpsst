import itertools
from collections import defaultdict

from etl_framework.common.utils.app_logger import get_logger

_log = get_logger("etlframework.common_app.utils_collections")


def first_or_default(predicate, iterable, default_if_not_found=None):
    _log.debug("first_or_default")
    for x in itertools.ifilter(predicate, iterable):
        return x

    return default_if_not_found


def list_product(lists, char_sep="."):
    """
    Method that creates the product of the values of several lists and joins them with a character, the default is "."

    - :param lists: The lists where to use in the product
    - :param char_sep: The character to use to separate the elements of each list
    - :return: The product of all the lists
    """
    _log.debug("Getting product of lists %s" % lists)
    return [char_sep.join(col) for col in itertools.product(*lists)]


def flatten_list(list_to_flatten):
    """
    Method to flatmap a list of lists

    - :param list_to_flatten: The list to flatten
    - :return: The flattened list
    """
    _log.debug("Flattening list %s" % list_to_flatten)
    return [item for sub_list in list_to_flatten for item in sub_list]


def combine_elements_by_key(dict_element):
    """
    Inverts and groups dictionary keys by values.
    E.g.:
        Input={'2018-10-10':'date', 'cme':'file_type', '2018-10-11':'date'}
        Result=[('date', ['2018-10-10', '2018-10-11']), '(file_type', ['cme'])]

    - :param dict_element: Dictionary to combine
    - :return: list_of_dicts: Inverted and grouped by list
    """
    list_of_dicts = defaultdict(list)
    for k, v in sorted(dict_element.iteritems()):
        list_of_dicts[v].append(k)
    return list_of_dicts


def order_by_key(xs, ys):
    """
    Orders list of tuples [xs] based on [ys]'s order using [xs]'s first element
    E.g.:
        Input=
            xs= [('date', ['2018-10-10', '2018-10-11']), '(file_type', ['cme'])]
            ys= ['file_type', 'date']
        Output = ['(file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]

    - :param xs: List of tuples to order
    - :param ys: List that defines order
    - :return:  Ordered list based on [ys]'s order
    """
    return [(k, xs[k]) for k in ys if k in xs]


def cartesian_product_over_dictionary(xs):
    """
    Generates cartesian product of all elements in list
    E.g.:
        Input= ['(file_type', ['cme']), ('date', ['2018-10-10', '2018-10-11'])]
        Output = [(('file_type', 'cme'), ('date', '2018-10-10')), (('file_type', 'cme'), ('date', '2018-10-11'))]

    - :param xs: List to generate cartesian product
    - :return: Cartesian product of list
    """
    return list(itertools.product(*[zip(itertools.repeat(k), v) for k, v in xs]))


def not_duplicated_dictionary_values(param):
    """
    Checks if a dictionary does not have duplicates and writes to log if false

    - :param param: Parameter to check
    - :return: True if no duplicates found and False if duplicates found
    """

    if len(param.values()) == len(set(param.values())):
        return True
    else:
        _log.error("Error: Input param has duplicated values on "
                   + "Original = ["
                   + ", ".join(param.values())
                   + "] | Set = ["
                   + ", ".join(set(param.values())) + "]")
        return False


def has_element_dictionary_key(dictionary, element):
    """
    Checks if a element exists in a dictionary and writes to log if false

    - :param dictionary: Dictionary to check against
    - :param element: Element to check is in dictionary
    - :return: True if exists and false if not
    """

    if element in dictionary:
        return True
    else:
        _log.error("Error: Element ["
                   + element
                   + "] does not exists in the dictionary ["
                   + ", ".join(dictionary.keys())
                   + "]")
        return False


def check_if_subset_of_list(xs, ys):
    """
    Checks if all elements of a list exist on another list

    - :param xs: List to check if all elements exists
    - :param ys: List to check on
    - :return: True if all elements exist and false if not
    """
    if set(xs).issubset(ys) and xs:
        return True
    else:
        _log.error("Error: All elements of list ["
                   + ", ".join(xs)
                   + "] don't exist in ["
                   + ", ".join(ys)
                   + "]")
        return False
