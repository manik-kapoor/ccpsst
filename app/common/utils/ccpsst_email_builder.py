def build_email_subject(env, dataset_name, stage):
    """
    Returns the CCPSST Notification Email subject
    :param env: Environment
    :param dataset_name: Dataset Name
    :param stage: Ingestion pipeline stage
    :return: Subject message
    """
    return "CCPSST[%s] - %s - %s Failed" % (env, dataset_name, stage)


def build_email_message(dataset_name, zip_file_name, message, xml_file_name=None):
    """
    Returns the email message for the CCPSST Notification Email.
    Since some emails might be sent before having an XML file name defined, xml_file_name is an optional parameter
    :param dataset_name: Dataset Name
    :param zip_file_name: Zip File name
    :param message: Message to add
    :param xml_file_name: XML File name
    :return: Email message
    """
    def email_body():
        body = "Dataset name: %s\n\nBeeds File name: %s\n\n"
        xml_file_message = "XML File Name: %s\n\n"
        if xml_file_name is not None:
            body = (body + xml_file_message) % (dataset_name, zip_file_name, xml_file_name)
        else:
            body = body % (dataset_name, zip_file_name)
        return body
    return email_body() + message
