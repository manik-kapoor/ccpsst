class ExceptionMessage(object):
    INGESTION_FAILED = "Failed to ingest the XML: %s"
    NO_MATCHING_LEI = 'No matching CCP Name could be found in party data for the corresponding LEI and reporting_period_start date in reporting header data. The application has stopped.'
    DUPLICATE_SUBMISSION = ' - this file has been already ingested in the structured zone. The application has stopped.'
    SKIP_TABLE_STRUCTURED = 'Since the record count is 0, hence skipping transformation and writing data into Structured zone for the table '
    DATASET_NAME_INVALID= ' - this file has an invalid dataset name.'
