from app.constants.tables.detailed_results import DQDetailedResultsTable as Detailed


class DQOverallResultsTable(object):
    EXECUTION_ID = Detailed.EXECUTION_ID
    CCP_NAME = 'ccp_name'
    SUBMISSION_NAME = 'submission_name'
    SUBMISSION_TIMESTAMP= 'submission_timestamp'
    RULESET_NAME = 'ruleset_name'
    TIMESTAMP = 'timestamp'
    RESULT = 'result'
