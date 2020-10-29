import logging
from app.structured_zone.tables import tables as submission_tables
from app.structured_zone.tables.submission_signoff import SubmissionSignoff
from app.structured_zone.tables.dq_detailed_results import DQDetailedResults
from app.structured_zone.tables.dq_overall_results import DQOverallResults
from app.structured_zone.tables.dq_per_rule_results import DQPerRuleResults
from app.structured_zone.tables.dq_rules import DQRules

from cicd.utilities.hive import create_database, drop_database, create_table

log = logging.getLogger("database_actions")


def drop_databases(hc, databases):
    """
    Drops a list of hive databases in cascade mode if they exist.
    :param hc: The hive context.
    :param databases: A list of hive databases.
    """

    for database in databases:
        log.info("Dropping database: {0}".format(database))
        drop_database(hc, database)


def create_databases(hc, databases):
    """
    Creates a list of databases in hive if they do not already exist.
    :param hc: The hive context.
    :param databases: A list of hive databases.
    """

    for database in databases:
        log.info("Creating database: {0}".format(database))
        create_database(hc, database)


def create_submission_tables(hc, database, file_format):
    """
    Creates all the submission tables.
    :param hc: The hive context.
    :param database: The database to create the tables in.
    :param file_format: The file format of the table.
    """

    for table in submission_tables:
        log.info("Creating table: {0}".format(table.table_name))
        create_table(hc, database, table, file_format)


def create_complex_validation_tables(hc, database, file_format):
    """
    Creates all the complex validation tables.
    :param hc: The hive context.
    :param database: The database to create the tables in.
    :param file_format: The file format of the table.
    """

    complex_validation_tables = [DQRules(), DQOverallResults(), DQPerRuleResults(), DQDetailedResults()]
    for table in complex_validation_tables:
        log.info("Creating table: {0}".format(table.table_name))
        create_table(hc, database, table, file_format)


def create_submission_signoff_tables(hc, database, file_format):
    """
    Creates all the submission sign-off tables.
    :param hc: The hive context.
    :param database: The database to create the tables in.
    :param file_format: The file format of the table.
    """

    log.info("Creating table: {0}".format(SubmissionSignoff().table_name))
    create_table(hc, database, SubmissionSignoff(), file_format)
