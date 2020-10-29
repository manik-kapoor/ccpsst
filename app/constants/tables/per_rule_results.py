from app.constants.tables.detailed_results import DQDetailedResultsTable as Detailed
from app.constants.tables.overall_results import DQOverallResultsTable as Overall


class DQPerRuleResultsTable(object):
    EXECUTION_ID = Overall.EXECUTION_ID
    RULE_ID = Detailed.RULE_ID
    RESULT = Overall.RESULT
