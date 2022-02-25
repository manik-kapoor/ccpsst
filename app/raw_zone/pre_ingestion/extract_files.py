import re

from etl_framework.common.constants.operators import BLANK_STRING, RETURN_DETAILS
from etl_framework.common.utils import utils_zip as zu
from etl_framework.common.data_access import utils_paths as up
from etl_framework.common.utils.app_logger import get_logger
from etl_framework.common.utils.util_functions import extract_integer_from_number_in_string_format
from etl_framework.common.utils.utils_datetime import convert_current_timestamp_to_string
from etl_framework.common.utils.utils_zip import write_to_file, write_file_contents_from_zip_to_destination
from etl_framework.common.utils.xml_utilities.general_functions import get_tag_value, get_xml_object_from_raw_input, \
    add_new_tag_to_element_tree, pretty_print_xml_object

from app.common.constants.constants import PRE_INGESTION, DATASET_NOT_AVAILABLE, ZIP_FORMAT, ICEU_LONG_NAME, \
    LCHL_LONG_NAME, LMEC_LONG_NAME
from app.common.constants.regex_constants import XML_FOLDER_NAME_REGEX
from app.common.utils.ccpsst_email_builder import *
from app.raw_zone.constants.error_message import ErrorMessage

log = get_logger('Execution')


def extract_manifest_and_xml(arguments, json_config, send_email, zip_file, zip_file_name, env):
    """
    Extracts both the Manifest and the XML files from the zip file. Before extracting, it checks whether
    the zip file contains both files on the correct location. If not, than the files won't be extracted and the
    a notification will be sent.

    :param arguments: Application arguments
    :param json_config: JSON Config file
    :param send_email: Boolean flag to check whether the email addresses are valid
    :param zip_file: The zip file object
    :param zip_file_name: The zip file name
    :param env : Environment name
    :return:
    """
    zip_contains_manifest = zu.is_file_in_zip(zip_file=zip_file, file_extension='manifest')
    zip_contains_xml = zu.is_file_in_zip(zip_file=zip_file, file_extension='xml',
                                         folder=json_config['zip_submission_file_path'])
    if not zip_contains_xml:
        # The outer zip doesn't contain an xml file. Check whether there is an inner zip and look for an xml file there.
        child_zip_file_path = zu.get_child_zip_file_path(zip_file=zip_file)

        if child_zip_file_path is not None and len(child_zip_file_path) != 0:
            child_zip_file = zu.get_child_zip_file_inside_zip_file(parent_zip_file=zip_file,
                                                                child_zip_file_path=child_zip_file_path)

            if child_zip_file is not None:
                zip_contains_xml = zu.is_file_in_zip(zip_file=child_zip_file, file_extension='xml', folder='')
                # Need to re-open the parent zip file after opening the child zip
                parent_zip_file_full_path = zip_file.filename
                zip_file = zu.get_source_zip_file(path=parent_zip_file_full_path)

    if zip_contains_manifest and zip_contains_xml:
        manifest_contents = zu.get_contents_from_file_inside_zip(zip_file=zip_file)
        manifest_xml_object = get_xml_object_from_raw_input(xml_raw_input=manifest_contents)

        new_xml_file_name, ccp_name, dataset_name = _extract_xml_file(output_path=arguments.xml_output_path,
                                                                      json_config=json_config,
                                                                      manifest_xml_object=manifest_xml_object,
                                                                      zip_file=zip_file,
                                                                      zip_file_name=zip_file_name,
                                                                      sender=arguments.sender_email,
                                                                      recipient=arguments.recipient_email,
                                                                      send=send_email, env=env)

        manifest_file_name = _extract_manifest_file(output_path=arguments.manifest_output_path, zip_file=zip_file,
                                                    manifest_xml_object=manifest_xml_object, json_config=json_config,
                                                    xml_file_name=new_xml_file_name)
        return new_xml_file_name, manifest_file_name, ccp_name, dataset_name

    else:
        log.error(ErrorMessage.MISSING_FILE)
        exit_with_ccpsst_notification(
            message=ErrorMessage.MISSING_FILE, sender=arguments.sender_email, recipient=arguments.recipient_email,
            env=arguments.environment, dataset_name=DATASET_NOT_AVAILABLE, stage=PRE_INGESTION,
            zip_file_name=zip_file_name, send_email=send_email)


def _extract_xml_file(output_path, json_config, manifest_xml_object, zip_file, zip_file_name, sender, recipient, send,
                      env):
    """
    Extracts the XML file to the output_path location with a unique name generated
    :param output_path: Output Path
    :param json_config: Json Config
    :param manifest_xml_object: Manifest Element Tree object
    :param zip_file: Zip file that contains the XML
    :param zip_file_name: Zip File Name
    :param sender: Sender email address
    :param recipient: Recipient email address
    :param send: Send email if emails are valid
    :param env: Environment name
    """
    log.info('Check if xml is in nested zip file')
    child_zip_file_path = zu.get_child_zip_file_path(zip_file=zip_file)
    # if child_zip_file_path is none then there is no sub-level zip folders
    if child_zip_file_path == "":
        log.info('Start extracting XML File')
        file_path = zu.get_file_path_from_folder_in_zip(zip_file=zip_file,
                                                        folder=json_config['zip_submission_file_path'],
                                                        extension='xml')
        new_file_name, ccp_name, dataset_name = generate_xml_filename(json_config=json_config,
                                                                      manifest_file=manifest_xml_object,
                                                                      zip_file_name=zip_file_name, zip_file=zip_file,
                                                                      sender=sender,
                                                                      recipient=recipient, send=send, env=env)
        write_file_contents_from_zip_to_destination(zip_file=zip_file, path_inside_zip=file_path,
                                                    file_name=new_file_name,
                                                    destination_path=output_path)
        log.info('Finished writing XML File to %s' % output_path)
    else:
        log.info('XML is in nested zip file, start extracting XML File')
        child_zip_file = zu.get_child_zip_file_inside_zip_file(parent_zip_file=zip_file,
                                                               child_zip_file_path=child_zip_file_path)

        file_path = zu.get_file_path_from_folder_in_zip(zip_file=child_zip_file,
                                                        folder='',
                                                        extension='xml')
        # Need to reopen the parent zip file after opening child zip file
        parent_zip_file_full_path = zip_file.filename
        zip_file = zu.get_source_zip_file(path=parent_zip_file_full_path)

        new_file_name, ccp_name, dataset_name = generate_xml_filename(json_config=json_config,
                                                                      manifest_file=manifest_xml_object,
                                                                      zip_file_name=zip_file_name,
                                                                      zip_file=zip_file,
                                                                      sender=sender,
                                                                      recipient=recipient, send=send, env=env)
        write_file_contents_from_zip_to_destination(zip_file=child_zip_file, path_inside_zip=file_path,
                                                    file_name=new_file_name,
                                                    destination_path=output_path)

        log.info('Finished writing XML File to %s' % output_path)

    return new_file_name, ccp_name, dataset_name


def _extract_manifest_file(output_path, zip_file, manifest_xml_object, json_config, xml_file_name):
    """
    Extracts the Manifest file from the Zip file
    :param output_path: The output path to extract the Manifest File to
    :param zip_file: The Zip file that contains the file
    :param manifest_xml_object: The Manifest Element Tree object
    :param json_config: The JSON Config file
    :param xml_file_name: XML File name to be added to the manifest
    :return: Manifest Element Tree object to be parsed
    """
    log.info('Start extracting Manifest File')
    manifest_file_name = zu.get_file_name_from_zip_file(zip_file=zip_file)
    xml_with_new_tag = add_new_tag_to_element_tree(xml=manifest_xml_object,
                                                   new_tag_name=json_config['manifest_xml_file_name_tag'],
                                                   new_tag_value=xml_file_name,
                                                   parent_tag=json_config['manifest_xml_file_name_path'])
    content = pretty_print_xml_object(xml_obj=xml_with_new_tag)
    write_to_file(destination_path=output_path, file_contents=content, file_name=manifest_file_name)
    log.info('Finished writing Manifest File to %s' % output_path)
    return manifest_file_name


def generate_xml_filename(json_config, manifest_file, zip_file_name, zip_file, sender, recipient, send, env):
    """
    Generates a filename for the XML file based on the current timestamp and
    the FirmName and RevisionNumber tags that the header contains.

    :param json_config: JSON Config file
    :param manifest_file: Manifest file
    :param zip_file_name: Zip File Name
    :param zip_file: Zip File object
    :param sender: Sender email address
    :param recipient: Recipient email address
    :param send: Send email if emails are valid
    :param env: Environment name
    :return: File name
    """
    log.info('Extracting CCP name, Dataset name, Reference and Version from XML')

    old_ccp_name = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_ccp_name_path'],
                                 tag_to_find=json_config['manifest_ccp_name_tag'])
    ccp_name = old_ccp_name
    try:
        if ICEU_LONG_NAME in old_ccp_name:
            ccp_name = old_ccp_name.replace(ICEU_LONG_NAME, "ICEU")
            log.info('CCP Name: ' + ccp_name)
        elif LCHL_LONG_NAME in old_ccp_name:
            ccp_name = old_ccp_name.replace(LCHL_LONG_NAME, "LCHL")
            log.info('CCP Name: ' + ccp_name)
        elif LMEC_LONG_NAME in old_ccp_name:
            ccp_name = old_ccp_name.replace(LMEC_LONG_NAME, "LMEC")
            log.info('CCP Name: ' + ccp_name)
        else:
            exit_with_ccpsst_notification(
                message=ErrorMessage.CCP_NAME_IS_NOT_VALID,
                sender=sender,
                recipient=recipient,
                env=env,
                dataset_name=DATASET_NOT_AVAILABLE,
                stage=PRE_INGESTION,
                zip_file_name=zip_file_name + "." + ZIP_FORMAT,
                send_email=send)
    except NameError:
        exit_with_ccpsst_notification(
            message=ErrorMessage.CCP_NAME_NOT_FOUND,
            sender=sender,
            recipient=recipient,
            env=env,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name + "." + ZIP_FORMAT,
            send_email=send)

    ccp_lei = get_tag_value(
        element_tree=validate_and_get_ccp_lei(json_config, manifest_file, zip_file, zip_file_name, recipient, sender,
                                              send, env),
        xml_path=json_config['ccp_lei_path'],
        tag_to_find=json_config['ccp_lei_tag'])

    log.info('CCP LEI: ' + str(ccp_lei))
    if ccp_lei == BLANK_STRING or ccp_lei is None:
        exit_with_ccpsst_notification(
            message=ErrorMessage.CCP_LEI_MISSING_VALUE_OR_TAG,
            sender=sender,
            recipient=recipient,
            env=env,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name + "." + ZIP_FORMAT,
            send_email=send)

    dataset = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_dataset_name_path'],
                            tag_to_find=json_config['manifest_dataset_name_tag'])

    reference = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_xml_file_name_path'],
                              tag_to_find=json_config['manifest_reference_tag'])

    log.info('Reference : ' + reference)

    submission_version = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_xml_file_name_path'],
                                       tag_to_find=json_config['manifest_submission_pack_version_tag'])

    version = 'V' + str(extract_integer_from_number_in_string_format(submission_version))
    log.info('Version: ' + version)

    datetime = convert_current_timestamp_to_string()

    file_name = '_'.join([zip_file_name, ccp_name, ccp_lei, dataset, datetime, reference, version])
    file_name_trimmed = file_name.replace(' ', '')

    log.info('Name of the file to be extracted is: %s' % file_name_trimmed)

    return file_name_trimmed + '.xml', ccp_name, dataset


def validate_and_get_ccp_lei(json_config, manifest_file, zip_file, zip_file_name, recipient, sender, send, env):
    """
    Extracts the CCP Lei from the submission file. The CCP Lei is inside an XML indicated by the tag
    schemaDataXMLFileName on the Manifest file.
    :param json_config: JSON Config file
    :param manifest_file: Manifest File
    :param zip_file: Zip File
    :param zip_file_name: Zip file name
    :param recipient: Email receiver
    :param sender: Email sender
    :param send: Send notification if both emails are valid
    :param env: Environment name
    """
    form_set_values = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_formsets_path'],
                                    tag_to_find=json_config['manifest_formsets_tag'], return_all_values=True)
    form_set_values = [x.strip(' ') for x in form_set_values]
    file_index = None
    try:
        file_index = form_set_values.index(RETURN_DETAILS)
    except ValueError:
        exit_with_ccpsst_notification(
            message=ErrorMessage.CCP_LEI_MISSING_RETURN_DETAILS,
            sender=sender,
            recipient=recipient,
            env=env,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name + "." + ZIP_FORMAT,
            send_email=send)

    form_set_file_name = get_tag_value(element_tree=manifest_file, xml_path=json_config['manifest_formsets_file_path'],
                                       tag_to_find=json_config['manifest_formsets_file_tag'],
                                       nth_tag_value=file_index + 1)
    if form_set_file_name == BLANK_STRING:
        exit_with_ccpsst_notification(
            message=ErrorMessage.CCP_LEI_MISSING_FORMSET_FILE_NAME,
            sender=sender,
            recipient=recipient,
            env=env,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name + "." + ZIP_FORMAT,
            send_email=send)

    log.info("formset file name found {0}".format(form_set_file_name))
    log.info("json_config['ccp_lei_file_path'] {0}".format(json_config['ccp_lei_file_path']))
    folder_exists = any(
        [re.match(XML_FOLDER_NAME_REGEX.format(folder=json_config['ccp_lei_file_path']), path) for path in
         zip_file.namelist()])
    if not folder_exists:
        exit_with_ccpsst_notification(
            message=ErrorMessage.CCP_LEI_MISSING_XML_FOLDER,
            sender=sender,
            recipient=recipient,
            env=env,
            dataset_name=DATASET_NOT_AVAILABLE,
            stage=PRE_INGESTION,
            zip_file_name=zip_file_name + "." + ZIP_FORMAT,
            send_email=send)

    file_paths = zu.get_file_path_from_folder_in_zip(zip_file=zip_file, folder=json_config['ccp_lei_file_path'],
                                                     extension='xml', get_all_files=True)
    for file_name in file_paths:
        if form_set_file_name in file_name:
            xml = get_xml_object_from_raw_input(zip_file.read(file_name))
            log.info("file found and returning xml object")
            return xml

    exit_with_ccpsst_notification(
        message=ErrorMessage.CCP_LEI_MISSING_XML_FILE,
        sender=sender,
        recipient=recipient,
        env=env,
        dataset_name=DATASET_NOT_AVAILABLE,
        stage=PRE_INGESTION,
        zip_file_name=zip_file_name + "." + ZIP_FORMAT,
        send_email=send)
