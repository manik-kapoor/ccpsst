import logging
import re
from StringIO import StringIO
from xml.etree import ElementTree

from lxml import etree

from app.constants.operators import *

log = logging.getLogger('CCPSST - XML Parser')


def get_tag_value(element_tree, xml_path, tag_to_find, number_of_tags_required=1, nth_tag_value=None,
                  return_all_values=False, remove_namespace=True):
    """
    Method that returns the value of a tag within a certain xml path of an element tree object.
    :param element_tree: The element tree object where the path and tag with the value are
    :param xml_path: The xml path where the tag with the value is
    :param tag_to_find: The tag where the value is
    :param number_of_tags_required: The number of tags that should exists with the name tag to find.
    :param remove_namespace: Remove namespace
    :param return_all_values: Returns all values for given path if multiple tags are available.
    :param nth_tag_value: Returns the nth value from the available values.
    :return: The value of the tag
    """
    log.info("Getting value within " + xml_path + " inside tag " + tag_to_find)
    element_tree_without_namespace = remove_xml_namespace_from_xml_tags(
        element_tree) if remove_namespace else element_tree
    elements = element_tree_without_namespace.findall(xml_path)
    file_names = filter(lambda elem: elem != BLANK_STRING, map(lambda elem: elem.find(tag_to_find).text if elem.find(
        tag_to_find) is not None else BLANK_STRING, elements))
    if nth_tag_value is not None:
        if len(file_names) < nth_tag_value:
            log.warn(
                "Maximum number of occurrences are " + str(len(file_names)) + " But requested for " + str(
                    nth_tag_value) + "hence returning blank string")
            return BLANK_STRING
        return file_names[nth_tag_value - 1]
    if return_all_values:
        return file_names
    elif len(file_names) == number_of_tags_required or len(file_names) == number_of_tags_required + 1:
        file_name = file_names[0]
        log.info("Value is " + str(file_name))
        return file_name
    else:
        log.warn("Either unmatched tag occurred or More than " + str(
            number_of_tags_required + 1) + " tag occurred, returning empty string for attribute match")
        return BLANK_STRING


def remove_xml_namespace_from_xml_tags(xml_etree):
    """
    Method to remove the xml namespace from its tags
    :param xml_etree: The element tree object that contains the xml
    :return: Tne element tree object of the new xml
    """
    log.info("Removing xml namespace from element tags")
    for element in xml_etree.getiterator(SELECT_ALL):
        if element.tag is not None:
            remove_xml_namespace_from_single_tag(element)
    return xml_etree


def remove_xml_namespace_from_single_tag(element):
    """
    Method to remove the namespace from a single tag present in an element object
    :param element: The element object from the lxml python package
    :return: The new element object with the namespace removed from the tag
    """
    xml_namespace = re.match('\{.*\}', element.tag)
    text_to_remove = xml_namespace.group(0) if xml_namespace else BLANK_STRING
    element.tag = element.tag.replace(text_to_remove, BLANK_STRING)


def get_xml_object_from_contents(xml_contents):
    """
    Method to create an xml object from the xml contents
    :param xml_contents: The contents (string) of an xml
    :return: An element tree object from the lxml python package
    """
    log.info("Getting XML object from XML file")
    parser = etree.XMLParser(remove_blank_text=True)
    return remove_whitespace_from_xml(etree.parse(StringIO(xml_contents), parser))


def remove_whitespace_from_xml(xml_etree):
    """
    Method to remove whitespace from all xml tags in case they exist. This uses the psd_btl/dev/GenericValidation.py
    remove whitespace code from psd btl project
    :param xml_etree: The element tree object that contain the xml tags to remove whitespace from
    :return: An element tree object from the lxml python package with whitespaces removed from the tags
    """
    log.info("Removing whitespaces from element text")
    for element in xml_etree.iter(SELECT_ALL):
        if element.text is not None:
            element.text = element.text.strip()
    return xml_etree


def get_element_tree_from_xml_contents(xml_contents):
    """
    Method to return the contents of an xml as an element tree object
    :param xml_contents: Contents of the XML file as string
    :return: ElementTree
    """
    return ElementTree.fromstring(xml_contents)
