import logging

from app.common.constants.constants import HIVE_CSV_FORMAT

from cicd.utilities import database_actions

log = logging.getLogger("worker")


def initialise_database(hc, structured_database, dq_database):
    """
    Creates the hive databases and tables required for local development on the workbench.

    - Note that all tables are created with CSV formatting to enable easier modification.

    :param hc: The hive context.
    :param structured_database: The name of the structured database.
    :param dq_database: The name of the dq database.
    """

    databases = [structured_database, dq_database]

    log.info("Dropping existing databases.")
    database_actions.drop_databases(hc, databases)

    log.info("Creating new databases.")
    database_actions.create_databases(hc, databases)

    log.info("Creating Submission tables.")
    database_actions.create_submission_tables(hc, structured_database, HIVE_CSV_FORMAT)

    log.info("Creating Complex Validation tables.")
    database_actions.create_complex_validation_tables(hc, dq_database, HIVE_CSV_FORMAT)

    log.info("Creating Submission Sign-off tables.")
    database_actions.create_submission_signoff_tables(hc, structured_database, HIVE_CSV_FORMAT)
