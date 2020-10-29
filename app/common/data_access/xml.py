from app.common.constants.constants import XML_ROWTAG, HIVE_XML_FORMAT


def read_xml_as_dataframe(hc, file_path, xml_tag, schema=None):
    """
    Reads XML file as a dataframe.
    Uses an option rowTag to specify from which tag should the XML be parsed

    :param hc: HiveContext
    :param file_path: Path to the XML File
    :param xml_tag: XML Tag to read from
    :param schema
    :return: Dataframe
    """
    return hc.session().read.format(HIVE_XML_FORMAT).option(XML_ROWTAG, xml_tag).load(file_path, schema=schema)
