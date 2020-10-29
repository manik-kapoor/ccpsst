class ErrorMessage(object):
    DOWNLOAD_NOT_COMPLETE = 'The file download has not been complete'
    ZIP_FILE_IS_CORRUPT = 'The ZIP file is ingested is corrupt'
    MISSING_FILE = 'The zip file is missing the XML or the Manifest file'
    INVALID_XML = 'The validation of the XML schema against the XSD has failed.'
    CCP_LEI_MISSING_RETURN_DETAILS = 'Missing Return Details in formset tag of Manifest XML file'
    CCP_LEI_MISSING_FORMSET_FILE_NAME = 'Missing XML file name in formset tag of Manifest XML file'
    CCP_LEI_MISSING_XML_FILE = 'Missing XML file in XML folder'
    CCP_LEI_MISSING_XML_FOLDER = 'Missing XML folder in ZIP file'
    CCP_LEI_MISSING_VALUE_OR_TAG = 'Missing CCP_LEI value or tag in XML file'
    FILE_NOT_AVAILABLE = 'The file %s is not available on HDFS to be processed'
    EXTRACTION_FAILURE = 'Something went wrong with the extraction of the files. Either the files are stuck in the ' \
                         'ETL folder or they were not uploaded to HDFS.'
