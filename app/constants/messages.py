class EmailMessage(object):
    INGESTION_SUCCESS = ' Zone ingestion process has completed'
    INGESTION_FAILED = ' Zone ingestion process has Failed, Please have a look in logs'
    NO_SUCCESS_EARLY_STAGE_MIL = ' Zone has Success record entry is not available in master ingestion log table for given input file, Exiting the process as ingestion for this stage should occur first'
    SUCCESS_EARLY_STAGE_MIL = ' Zone has Success record entry in master ingestion log table for given input file'
    SUCCESS_ALREADY_MIL = ' Zone already has Success record entry in master ingestion log table for given input file, exiting the process.'
    NO_MATCHING_COUNT = 'Count of records in structured and refined zone do not match. No data will be written in the refined zone.'

