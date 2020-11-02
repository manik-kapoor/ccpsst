import logging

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




