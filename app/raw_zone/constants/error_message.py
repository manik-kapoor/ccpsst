class ErrorMessage(object):
    DOWNLOAD_NOT_COMPLETE = 'The file download has not been complete'
    ZIP_FILE_IS_CORRUPT = 'The ZIP file is ingested is corrupt'
    MISSING_FILE = 'The zip file is missing the XML or the Manifest file'
    INVALID_XML = 'The validation of the XML schema against the XSD has failed.'
    XSD_VALIDATION_FAILURE_LINE1 = "The CCPSST submission schema validation has failed for the following dataset: "
    XSD_VALIDATION_FAILURE_LINE2 = "Please find attached the errors generated from the validation of xml file : "
    XSD_VALIDATION_FAILURE_LINE3 = "Note: For the better view of attached error log, please open the attachment in  Notepad++."
    BEEDS_ZIP_FILE_FAILURE = "BEEDS distribution file : "
    XSD_VALIDATION = "XML validation failed"
    CCP_LEI_MISSING_RETURN_DETAILS = 'Missing Return Details in formset tag of Manifest XML file'
    CCP_LEI_MISSING_FORMSET_FILE_NAME = 'Missing XML file name in formset tag of Manifest XML file'
    CCP_LEI_MISSING_XML_FILE = 'Missing XML file in XML folder'
    CCP_LEI_MISSING_XML_FOLDER = 'Missing XML folder in ZIP file'
    CCP_LEI_MISSING_VALUE_OR_TAG = 'Missing CCP_LEI value or tag in XML file'
    FILE_NOT_AVAILABLE = 'The file %s is not available on HDFS to be processed'
    EXTRACTION_FAILURE = 'Something went wrong with the extraction of the files. Either the files are stuck in the ' \
                         'ETL folder or they were not uploaded to HDFS.'
    DATASET_NAME_INVALID = 'The manifest file contains an invalid dataset: %s.'
    CCP_NAME_IS_NOT_VALID = 'The CCP Name from the file is not one that is recognised'
    CCP_NAME_NOT_FOUND = 'CCP name has not been found in tag'
