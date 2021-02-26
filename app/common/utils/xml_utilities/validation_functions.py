from etl_framework.common.utils.app_logger import get_logger

class_logger = get_logger("BOE-XmlValidationFunctions")


def is_xml_valid_against_xsd(xsd, xml):
    """
    Method that verifies if an XML object is valid against a XSD(XMLSchema) object.

    - :param xsd: The XSD(XMLSchema) object
    - :param xml: The element tree object that contains the xml
    - :return: True if xml is valid or False if not
    """
    class_logger.info("Validating XML against XSD")
    return xsd.validate(xml)


def get_xsd_error_log(xsd):
    """
    Method to return all the errors from the XSD(XMLSchema) object

    - :param xsd: The XSD(XMLSchema) object
    - :return: A string containing all the errors
    """
    class_logger.info("Getting error log from XSD object")
    return filter(lambda elem: elem is not None,
                  map(lambda error: str("Error in line " + str(error.line) + " with message " + error.message),
                      xsd.error_log))
