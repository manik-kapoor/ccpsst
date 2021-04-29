from etl_framework.common.utils.error_handler import exit_with_notification

from app.common.constants.constants import DATA_REPLICATION


def exit_with_ccpsst_notification(message, sender, recipient, env, dataset_name, stage, zip_file_name,
                                  xml_file_name=None, send_email=True, success=False, file_attachment=None):
    """
    Builds the subject and notification email and sends it to the recipient email.
    :param message: Notification message
    :param sender: Email sender
    :param recipient: Email recipient
    :param env: Environment
    :param dataset_name: Dataset name
    :param stage: Ingestion Stage
    :param zip_file_name: Zip FIle name
    :param xml_file_name: XML File Name
    :param send_email: Email to be sent
    :param success: True if exit the application successfully, False otherwise
    :param file_attachment: Includes attachment
    """
    subject, body = get_email_subject_and_body(env, dataset_name, stage, zip_file_name, message, xml_file_name, success)
    if stage == DATA_REPLICATION:
        success = True
    return exit_with_notification(body, sender, recipient, subject, send_email, success, file_attachment)


def get_email_subject_and_body(env, dataset_name, stage, zip_file_name, message, xml_file_name=None, success=False):
    """
    Retyrbs the subject and body templates for the email notification
    :param env: Environment
    :param dataset_name: Dataset Name
    :param stage: Ingestion pipeline stage
    :param zip_file_name: Zip File Name
    :param message: Notification message
    :param xml_file_name: XML File Name
    :param success: Success(True) or failure(false) message
    :returns:
        - subject
        - body
    """
    subject = build_email_subject(env, dataset_name, stage, success)
    body = build_email_message(dataset_name, zip_file_name, message, xml_file_name, stage)
    return subject, body


def build_email_subject(env, dataset_name, stage, success=False):
    """
    Returns the CCPSST Notification Email subject
    :param env: Environment
    :param dataset_name: Dataset Name
    :param stage: Ingestion pipeline stage
    :param success: Success(True) or failure(false) message
    :return: Subject message
    """
    if dataset_name is not None:
        return "CCPSST[%s] - %s - %s Succeeded" % (
            env, dataset_name, stage) if success else "CCPSST[%s] - %s - %s Failed" % (env, dataset_name, stage)
    else:
        return "CCPSST[%s] - %s - Files stuck in CCP folders" % (env, stage)


def build_email_message(dataset_name, zip_file_name, message, xml_file_name=None, stage=None):
    """
    Returns the email message for the CCPSST Notification Email.
    Since some emails might be sent before having an XML file name defined, xml_file_name is an optional parameter
    :param dataset_name: Dataset Name
    :param zip_file_name: Zip File name
    :param message: Message to add
    :param xml_file_name: XML File name
    :@param stage : Ingestion pipeline stage
    :return: Email message
    """

    def email_body():
        if dataset_name is not None:
            if stage == DATA_REPLICATION:
                body = "Dataset name: %s\n\nPartition value: %s\n\n"
            else:
                body = "Dataset name: %s\n\nBeeds File name: %s\n\n"
            xml_file_message = "XML File Name: %s\n\n"
            if xml_file_name is not None:
                body = (body + xml_file_message) % (dataset_name, zip_file_name, xml_file_name)
            else:
                body = body % (dataset_name, zip_file_name)
            return body
        else:
            return ""

    return email_body() + message
