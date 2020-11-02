import logging
import sys

from app.common.utils.context import initialize_hive_context, initialize_spark_context

from cicd.initialise_database.arguments import get_options
from cicd.initialise_database.worker import initialise_database

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("pipeline")


def run(hc, structured_database, dq_database):
    """
    Creates the hive databases and tables required for local development on the workbench.
    :param hc: The hive context.
    :param structured_database: The name of the structured database.
    :param dq_database: The name of the dq database.
    """

    initialise_database(
        hc,
        structured_database,
        dq_database
    )


if __name__ == '__main__':
    arguments = get_options(sys.argv)

    sc = initialize_spark_context(arguments)
    hc = initialize_hive_context(sc)

    log.info("Running Initialise Database.")

    run(
        hc=hc,
        structured_database=arguments.structured_database,
        dq_database=arguments.dq_database,
    )

    log.info("Finishing Initialise Database.")

    sc.stop()
    sys.exit()
