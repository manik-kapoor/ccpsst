import os
import re
from StringIO import StringIO
from xml.etree import ElementTree
from lxml import etree

from app.constants.operators import SELECT_ALL, BLANK_STRING
from etl_framework.common.utils.app_logger import get_logger

class_logger = get_logger("BOE-XmlGeneralFunctions")


def get_xsd_object_from_xsd_file(xsd_path):
    """
    Method that gets the XSD object from the given XSD file.

    - :param xsd_path: The absolute path to the XSD file
    - :return: An XMLSchema object from the lxml python package
    """
    class_logger.info("Getting XSD object from XSD file: %s" % xsd_path)
    return etree.XMLSchema(etree.parse(xsd_path))


def get_xml_object_from_raw_input(xml_raw_input):
    """
    Method to create an XML object from the raw xml contents/input

    - :param xml_contents: The contents (string) of an xml
    - :return: An element tree object from the lxml python package
    """
    class_logger.info("Parsing XML object from provided raw XML content/input.")
    parser = etree.XMLParser(remove_blank_text=True)
    return remove_whitespace_from_xml(etree.parse(StringIO(xml_raw_input), parser))


def remove_whitespace_from_xml(xml_etree):
    """
    Method to remove whitespace from all xml tags in case they exist. This uses the psd_btl/dev/GenericValidation.py
    remove whitespace code from psd btl project
    :param xml_etree: The element tree object that contain the xml tags to remove whitespace from
    :return: An element tree object from the lxml python package with whitespaces removed from the tags
    """
    class_logger.info("Removing whitespaces from element text")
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


def add_new_tag_to_element_tree(xml, new_tag_name, new_tag_value, parent_tag):
    """
    Method to add a new tag to an element tree object.

    - :param xml: The element tree object that contains the xml
    - :param new_tag_name: The new tag name
    - :param new_tag_value: The value of the new tag
    - :param parent_tag: The parent tag of the new tag
    - :return: The element tree object with the new tag
    """
    class_logger.info("Adding '%s' new tag with value '%s' to xml" % (new_tag_name, new_tag_value))
    new_tag = etree.SubElement(xml.getroot().find(parent_tag), new_tag_name)
    new_tag.text = new_tag_value
    return xml


def save_raw_input_to_xml_file(raw_input, file_name, path="/tmp/"):
    """
    Method to save raw input (string) to a file and close said file.

    - :param raw_input: String to write
    - :param file_name: File name where the string will be written to
    - :param path: The path of the file
    - :return: The location where the file was saved to
    """
    class_logger.info("Saving raw XML content to xml file at path: %s" % path)
    os.mkdir(path) if not os.path.exists(path) else None
    class_logger.info(path)
    file_location = os.path.join(path, file_name)
    class_logger.info(file_location)
    class_logger.info("Overwriting " + file_location + " with new XML content.")
    xml_file = open(file_location, "w")
    xml_file.write(raw_input)
    xml_file.close()
    return file_location


def pretty_print_xml_object(xml_obj):
    """
    Method to return the contents of an element tree object as a string correctly formatted (pretty-print).

    - :param xml: The element tree object that contains the xml
    - :return: A string of the xml contents correctly formatted
    """
    class_logger.info("Returning xml in pretty format")
    return etree.tostring(xml_obj.getroot(), pretty_print=True)


def remove_xml_namespace_from_xml_tags(xml_etree):
    """
    Method to remove the xml namespace from its tags
    :param xml_etree: The element tree object that contains the xml
    :return: Tne element tree object of the new xml
    """
    class_logger.info("Removing xml namespace from element tags")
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


def extract_xsd_version(xml_obj):
    """
    Method to get XSD version number from XML file

    - :param xml_obj: XML dom object
    - :return: XSD version number
    """
    class_logger.info("Extracting xsd version number from xml")
    xmlns = xml_obj.getroot().nsmap
    set_of_versions = set([v.split(':')[-1] for k, v in xmlns.iteritems() if re.match(r"(^urn:fsa-gov-uk:MER:[A-Z]{3}[0-9]{3}:)([0-9]{1,2})", v)])
    return list(set_of_versions)[0] if len(set_of_versions) == 1 else False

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
    class_logger.info("Getting value within " + xml_path + " inside tag " + tag_to_find)
    element_tree_without_namespace = remove_xml_namespace_from_xml_tags(
        element_tree) if remove_namespace else element_tree
    elements = element_tree_without_namespace.findall(xml_path)
    file_names = filter(lambda elem: elem != BLANK_STRING, map(lambda elem: elem.find(tag_to_find).text if elem.find(
        tag_to_find) is not None else BLANK_STRING, elements))
    if nth_tag_value is not None:
        if len(file_names) < nth_tag_value:
            class_logger.warn(
                "Maximum number of occurrences are " + str(len(file_names)) + " But requested for " + str(
                    nth_tag_value) + "hence returning blank string")
            return BLANK_STRING
        return file_names[nth_tag_value - 1]
    if return_all_values:
        return file_names
    elif len(file_names) == number_of_tags_required or len(file_names) == number_of_tags_required + 1:
        file_name = file_names[0]
        class_logger.info("Value is " + str(file_name))
        return file_name
    else:
        class_logger.warn("Either unmatched tag occurred or More than " + str(
            number_of_tags_required + 1) + " tag occurred, returning empty string for attribute match")
        return BLANK_STRING


def get_xml_object_from_contents(xml_contents):
    """
    Method to create an xml object from the xml contents
    :param xml_contents: The contents (string) of an xml
    :return: An element tree object from the lxml python package
    """
    class_logger.info("Getting XML object from XML file")
    parser = etree.XMLParser(remove_blank_text=True)
    return remove_whitespace_from_xml(etree.parse(StringIO(xml_contents), parser))


def get_xsd_object_from_xsd_contents(contents):
    """
    Returns the XSD object from a string
    :param contents: XSD Contents
    :return: XSD Element Tree
    """
    return etree.XMLSchema(etree.parse(StringIO(contents)))

