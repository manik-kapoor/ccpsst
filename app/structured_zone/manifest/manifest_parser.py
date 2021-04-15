import logging

from etl_framework.common.utils.xml_utilities.general_functions import get_tag_value
from etl_framework.common.constants.operators import BLANK_STRING

log = logging.getLogger('CCPSST - Structured Zone - Manifest file parser')


def get_attribute_value(tree, path, attribute):
    """
    Function to extract the value of an attribute of an XML tag

    :param tree: Element tree object
    :param path: Path to the tag
    :param attribute: Attribute to the extract
    :return: Attribute value
    """
    log.info('Finding ' + attribute + 'on path ' + path)
    return tree.find(path).get(attribute) if tree.find(path).get(attribute) is not None else BLANK_STRING


def get_element_from_tag(tree, path, tag):
    """
    Extracts an element from a tag of an element tree either if it's a value of a tag or an attribute of tag

    :param tree: Element Tree object
    :param path: Path to the tag
    :param tag: Tag/Attribute to extract
    :return: XML Tag/Attribute value
    """
    log.info('Extracting value from tag ' + tag)
    return get_attribute_value(tree, path, tag) if get_tag_value(tree, path,
                                                                 tag) is BLANK_STRING else get_tag_value(
        tree, path, tag)


def extract_values_from_xml_as_list(tree, config, key, path, tag):
    """
    Extracts all the XML tag values/attributes of the manifest file based on a dictionary config

    :param tree: Element Tree object
    :param config: Config
    :param key: Dictionary Key
    :param path: Path field to extract
    :param tag: Tag field to extract
    :return: List of values extracted from the manifest
    """
    values = []

    for element, _ in enumerate(config[key]):
        value = get_element_from_tag(tree, config[key][element][path], config[key][element][tag])
        values.append(value)

    log.info('The values ' + str(values) + 'were extracted')
    return values


def extract_values_from_xml_as_dict(tree, config, key, path, tag, col_name):
    """
    Extracts all the XML tag values/attributes of the manifest file based on a dictionary config
    :param tree: Element Tree object
    :param config: Config
    :param key: Dictionary Key
    :param path: Path field to extract
    :param tag: Tag field to extract
    :param col_name: Column name field to extract
    :return: Dictionary of values extracted from the manifest
    """
    values = {}

    for element, _ in enumerate(config[key]):
        value = get_element_from_tag(tree, config[key][element][path], config[key][element][tag])
        values[config[key][element][col_name]] = value

    log.info('The XML values were extracted')
    return values
