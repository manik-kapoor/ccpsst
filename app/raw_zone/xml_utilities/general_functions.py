from app.common.utils.app_logger import get_logger
import os
import re
from StringIO import StringIO
from lxml import etree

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
    Method to remove whitespace from all xml tags in case they exist.

    - :param xml_etree: The element tree object that contain the xml tags that need whitespace removed.
    - :return: An element tree object from the lxml python package with whitespaces removed from the tags
    """
    class_logger.info("Removing whitespaces from element text.")
    for element in xml_etree.iter("*"):
        if not element.text is None:
            element.text = element.text.strip()
    return xml_etree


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

    - :param xml_etree: The element tree object that contains the xml
    - :return: Tne element tree object of the new xml
    """
    class_logger.info("Removing xml namespace from element tags")
    for element in xml_etree.iter("*"):
        if element.tag is not None:
            remove_xml_namespace_from_single_tag(element)
    return xml_etree


def remove_xml_namespace_from_single_tag(element):
    """
    Method to remove the namespace from a single tag present in an element object

    - :param element: The element object from the lxml python package
    - :return: The new element object with the namespace removed from the tag
    """
    class_logger.info("Removing xml namespace from single tag")
    xml_namespace = re.match('\{.*\}', element.tag)
    text_to_remove = xml_namespace.group(0) if xml_namespace else ""
    element.tag = element.tag.replace(text_to_remove, "")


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