import logging
import re

from etl_framework.common.utils.error_handler import error_exit_program
from etl_framework.common.constants.operators import COMMA, PARENTHESES_LEFT, PARENTHESES_RIGHT, AT, COLON
from etl_framework.common.constants.constants import SPLIT, SLICE
from etl_framework.common.constants.regex_constants import COLUMN_NAME_REGEX

log = logging.getLogger("Extra Column Parser")


def split_func(item, value_to_match, tag_dict):
    """
    Function to replace column expression with value and perform split operation on it
    :param item : column item from the expression
    :param value_to_match:Extra column name/expression to get value for
    :param tag_dict:dictionary of all manifest tags with their values
    :return: value for expression after split operation
    """
    item_name = item.split(COMMA)[0]
    replaced_value = tag_dict[item_name].split(item.split(COMMA)[2])[int(item.split(COMMA)[3])]
    log.info("Tag to look into manifest is : " + item_name + ", Value to replace with : " + str(replaced_value))
    return value_to_match.replace(AT + PARENTHESES_LEFT + item + PARENTHESES_RIGHT, replaced_value)


def slice_func(item, value_to_match, tag_dict):
    """
    Function to replace column expression with value and perform slice operation on it
    :param item : column item from the expression
    :param value_to_match:Extra column name/expression to get value for
    :param tag_dict:dictionary of all manifest tags with their values
    :return: value for column expression after performing slicing on string
    """
    item_name = item.split(COMMA)[0]
    replaced_value = tag_dict[item_name]
    slice_param = item.split(COMMA)[2].split(COLON)
    if len(slice_param) == 1:
        replaced_value = replaced_value[int(slice_param[0])]
    elif len(slice_param) == 2:
        replaced_value = replaced_value[int(slice_param[0]):int(slice_param[1])]
    elif len(slice_param) == 3:
        replaced_value = replaced_value[int(slice_param[0]):int(slice_param[1]):int(slice_param[2])]
    else:
        error_exit_program("Wrong slice given for data slicing")
    log.info("Tag to look into manifest is : " + item_name + ", Value to replace with : " + str(replaced_value))
    return value_to_match.replace(AT + PARENTHESES_LEFT + item + PARENTHESES_RIGHT, replaced_value)


def selection_func(item, value_to_match, tag_dict):
    """
    Function to select appropriate operation for column expressions
    :param item : column item from the expression
    :param value_to_match:Extra column name/expression to get value for
    :param tag_dict:dictionary of all manifest tags with their values
    :return: value for column expression
    """
    if item.split(COMMA)[1] == SPLIT:
        return split_func(item, value_to_match, tag_dict)
    elif item.split(COMMA)[1] == SLICE:
        return slice_func(item, value_to_match, tag_dict)
    else:
        return "invalid function"


def replace_values(value_to_match, tag_dict):
    """
    Function to replace column expressions with values from manifest.
    :param value_to_match: Column name/expression to get value for
    :param tag_dict: dictionary of all manifest tags with their values
    :return: value for the input column
    """
    match = re.compile(COLUMN_NAME_REGEX)
    items = re.findall(match, value_to_match)
    for item in items:
        log.info("column expression item :" + item)
        if COMMA in item:
            value_to_match = selection_func(item, value_to_match, tag_dict)
        else:
            value_to_match = value_to_match.replace(AT + PARENTHESES_LEFT + item + PARENTHESES_RIGHT, tag_dict[item])
    log.info("Value fetched from manifest is :" + value_to_match)
    return value_to_match
