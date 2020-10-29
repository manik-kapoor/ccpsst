from StringIO import StringIO

from lxml import etree


def get_xsd_object_from_xsd_contents(contents):
    """
    Returns the XSD object from a string
    :param contents: XSD Contents
    :return: XSD Element Tree
    """
    return etree.XMLSchema(etree.parse(StringIO(contents)))
