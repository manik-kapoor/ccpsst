import itertools
import os
import subprocess

import uuid
from datetime import datetime
from etl_framework.common.data_access.utils_hdfs import list_folder
from etl_framework.common.utils import emailer
from etl_framework.common.utils import utils_collections
from etl_framework.common.utils.app_logger import get_logger
from etl_framework.common.utils.shell_interface import remove_file_from_hdfs
from pyspark.sql import Row

_state_logger = get_logger("State")
_logger = get_logger("Execution")


def _quote(s):
    """
    Quotes a string for use in a SQL statement.

    :param s: The string to be quoted, or None
    :type  s: str
    :return: The string wrapped in single quote characters, or "null" if None was received.
    :rtype: str
    """
    return '"' + s + '"' if s else "null"


def _current_timestamp():
    """
    Returns the current system time as an ISO8601 timestamp.
    """
    return datetime.utcnow().isoformat()


def _generate_export_location(dataset, export_id, environment, hdfs_endpoint=""):
    """
    Returns the standard location to which files will be exported.

    :param dataset: the dataset code for the source table
    :type dataset: str
    :param export_id: some identifier for this export
    :type export_id: str
    :param environment: the environment the code is running in
    :type environment: str
    :param hdfs_endpoint: the hdfs endpoint if the consumer needs an external address
    :type hdfs_endpoint: str
    :return: the directory for the exported data
    :rtype: str
    """
    #user = os.environ["USER"]
    return "{0}/boe-data/{1}/replication/export/{2}/{3}".format(hdfs_endpoint, environment, dataset, export_id)


def _generate_import_location(dataset, import_id, environment, hdfs_endpoint=""):
    """
    Returns the standard location from which data will be imported.

    :param dataset: the dataset code from the source table.
    :type dataset: str
    :param import_id: some identifier for this import
    :type import_id: str
    :param hdfs_endpoint: the HDFS endpoint for an external cluster
    :type hdfs_endpoint: str
    :return: the path to the directory containing the data being imported
    :rtype: str
    """
    return "{0}/boe-data/{1}/replication/import/{2}/{3}".format(hdfs_endpoint, environment, dataset, import_id)


class ReplicationIO(object):
    """
    Provides all the IO methods required by the replication system, to allow easier
    unit testing.
    """

    def __init__(self, hive_warehouse_session, replication_db, email_server_address, export_env_dir):
        """
        Initializes a new instance of the ReplicationIO class.

        :param hive_warehouse_session: The current connection to Hive
        :type hive_warehouse_session: HiveWarehouseSessionImpl
        :param replication_db: the name of the database that contains the deplication data.
        :type replication_db: str
        :param email_server_address: the address of the email server that can be used to send notification messages
        :type email_server_address: str
        """
        if not hive_warehouse_session:
            raise ValueError("hive_warehouse_session must be specified")
        if not replication_db:
            raise ValueError("replication_db_name must be specified")
        if not export_env_dir:
            raise ValueError("export_env_dir must be specified")

        try:
            hive_warehouse_session.setDatabase(replication_db)
            tables = hive_warehouse_session.showTables().collect()
            all_tables = [r[u"tab_name"] for r in tables]
            expected_tables = {u"destination_cluster",
                               u"source_table",
                               u"table_replication",
                               u"table_replication_cluster"}
            if not expected_tables.issubset(all_tables):
                raise ValueError(replication_db + " does not contain required tables")
        except Exception as e:
            _logger.error("could not validate " + replication_db, exc_info=e)
            raise

        self._hive_warehouse_session = hive_warehouse_session

        self._replication_db = replication_db

        self._email_server_address = email_server_address

        self._export_env_dir = export_env_dir

        self._subprocess_call = subprocess.call

        self._subprocess_check_output = subprocess.check_output

    def execute_updates(self, *update_commands):
        """
        Executes a series of DML statements. If any fail, either by exception or
        HiveWarehouseSession.executeUpdate returning False,

        :param update_commands: iterable of hql commands.
        :return: True iff all commands were executed without errors.
        """
        if not update_commands:
            raise ValueError("no commands specified")

        _logger.debug("executing updates")

        for cmd in update_commands:
            _logger.debug("executing: '{}'".format(cmd))

            try:
                result = self._hive_warehouse_session.executeUpdate(cmd)
            except Exception as e:
                _logger.error("Exception while executing update: {}".format(str(e)))
                result = False

            if result:
                _logger.debug("execution succeeded")
            else:
                _logger.error("execution failed - please investigate Spark logs and clean up as required")
                return False

        return True

    def get_table_partitions(self, db_name, table_name):
        _logger.debug("retrieving partitions for {}.{}".format(db_name, table_name))

        self._hive_warehouse_session.setDatabase(db_name)

        df_table_description = self._hive_warehouse_session.describeTable(table_name).collect()

        table_partitions = [r[0:2] for r in list(itertools.dropwhile(
            lambda x: x[0] != "# col_name", df_table_description))[1:]]

        return table_partitions

    def get_replication_data_for_table(self, table_name):
        """
        Retrieves the replication details for a table

        :param table_name: name in the format "db.table"
        :type table_name: str
        :return: The details of the table that needs to be replicated, or None if the table does not require
                 replication.
        :rtype: dict
        """
        query = "SELECT * FROM {0}.source_table WHERE table_name = '{1}' LIMIT 1".format(
            self._replication_db, table_name)

        src_tables = self._hive_warehouse_session.executeQuery(query).collect()

        return src_tables[0] if len(src_tables) > 0 else None

    def create_table_replication_entries(self,
                                         source_table_name,
                                         table_replication_data,
                                         table_replication_cluster_data):
        """
        Creates entries on table_replication and table_replication_cluster

        :param source_table_name: db-qualified name of the table being replicated
        :type source_table_name: str
        :param table_replication_data: data to be inserted into table_replication - list of pairs consisting of the id
          and the partition keys (None if the table is not partitioned)
        :type table_replication_data: List[(str, str)]
        :param table_replication_cluster_data: data to be inserted into table_replication_cluster - list of triples
          consisting of the id, cluster code and destination table name
        :type table_replication_cluster_data: List[(str, str, str)]
        :return: True if the data was successfully inserted
        :rtype: bool
        """
        insert_ts = _current_timestamp()

        values_template = "({}, {}, {}, {}, null, null)"

        table_replication_values = ",".join(values_template.format(_quote(row_id),
                                                                   _quote(source_table_name),
                                                                   _quote(p),
                                                                   _quote(insert_ts))
                                            for (row_id, p) in table_replication_data)

        insert_table_replication = "INSERT INTO {}.table_replication VALUES {}".format(self._replication_db,
                                                                                       table_replication_values)

        values_template = "({}, {}, {}, null, null, null, null)"

        table_replication_cluster_values = ",".join(values_template.format(_quote(row_id),
                                                                           _quote(cluster_code),
                                                                           _quote(destination_table_name))
                                                    for (row_id, cluster_code, destination_table_name)
                                                    in table_replication_cluster_data)

        insert_table_replication_cluster = "INSERT INTO {}.table_replication_cluster VALUES {}".format(
            self._replication_db,
            table_replication_cluster_values
        )

        return self.execute_updates(insert_table_replication, insert_table_replication_cluster)

    def get_outstanding_exports(self, dataset, partition_values=None):
        """
        Returns a list of all the tables that need to be exported.
        :param dataset: If specified, limits the results to those belonging to the dataset.
        :type dataset: basestring
        :@param partition_values : partition value as string
        """
        predicate = "WHERE dataset = '{0}' and partition_values = \"{1}\"".format(dataset, partition_values) if partition_values else "WHERE dataset = '{0}'".format(dataset)
        dataset_predicate = predicate if dataset else ""

        sql = """
SELECT   table_replication_id,
         source_table_name,
         dataset,
         partition_values,
         error_notification_recipients
FROM     {0}.vw_outstanding_exports
{1}
ORDER BY created_ts
        """.format(self._replication_db, dataset_predicate)

        return self._hive_warehouse_session.executeQuery(sql).collect()

    def run_export(self, source_table_name, table_replication_id, partition_values, export_location):
        export_start_ts = _current_timestamp()

        self._subprocess_call(["hdfs", "dfs", "-mkdir", "-p", export_location])

        self._subprocess_call(["hdfs", "dfs", "-chmod", "775", export_location])

        set_options = "SET distcp.options.pb="

        if partition_values:
            export = "EXPORT TABLE {0} PARTITION ({1}) TO '{2}'".format(source_table_name,
                                                                        partition_values.replace('"', "'"),
                                                                        export_location)
        else:
            export = "EXPORT TABLE {0} TO '{1}'".format(source_table_name, export_location)

        update = """UPDATE {0}.table_replication
SET    export_start_ts = {1}, 
       export_end_ts = date_format(current_timestamp, 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSS')
WHERE  id = {2}""".format(self._replication_db,
                          _quote(export_start_ts),
                          _quote(table_replication_id))

        # Shelling out to beeline to run the EXPORT TABLE through the HiveServer2 connection
        # rather than the native connection to HiveServer2-Interactive is *much* faster
        # at the time of writing.
        cmd = [
            "beeline",
            "--fastConnect=true",
            "--silent=true",
            '-e',
            set_options,
            '-e',
            export
        ]

        _logger.debug("Command line: \n" + " ".join(cmd) + "\n")

        try:
            output = self._subprocess_check_output(cmd, stderr=subprocess.STDOUT)

            _logger.debug("\n\n++++++\n" + output + "\n+++++++\n\n")

            if "FAILED" in output:
                return False
        except subprocess.CalledProcessError as e:
            _logger.error("Beeline failed:", exc_info=e)

            _logger.error("***" + e.output)

            return False

        return self.execute_updates(update)

    def get_outstanding_transfers(self, dataset):
        dataset_predicate = "WHERE dataset = '{}'".format(dataset) if dataset else ""

        sql = """
SELECT     table_replication_id, 
           dataset,
           destination_cluster_code,
           hdfs_endpoint,
           error_notification_recipients
FROM       {0}.vw_outstanding_transfers
{1}
        """.format(self._replication_db, dataset_predicate)

        return self._hive_warehouse_session.executeQuery(sql).collect()

    def get_outstanding_imports(self, dataset, partition_values=None):

        predicate = "WHERE dataset = '{0}' and partition_values = \"{1}\"".format(dataset, partition_values) if partition_values else "WHERE dataset = '{0}'".format(dataset)
        dataset_predicate = predicate if dataset else ""

        sql = """
SELECT     table_replication_id, 
           destination_cluster_code, 
           destination_table_name,
           notification_recipients,
           error_notification_recipients,
           hdfs_endpoint,
           hive_connection_string,
           partition_values,
           dataset
FROM       {0}.vw_outstanding_imports
{1}
        """.format(self._replication_db, dataset_predicate)

        return self._hive_warehouse_session.executeQuery(sql).collect()

    def run_transfer(self, src, destination):
        """
        Runs a distcp command to copy the files/directory at `src` to `dest`.

        :param src: The location of the  directory or file to be copied.
        :type src: str
        :param destination: the location to which the data will be copied
        :type destination: str
        :return: True if the command completed successfully
        :rtype: bool
        """
        hdfs_scheme = "hdfs://"

        if destination.startswith(hdfs_scheme):
            dest_namenode = destination[len(hdfs_scheme):].split('/', 2)[0]

            # don't try to renew the current ticket in the destination cluster
            token_renewal_exclude = "-Dmapreduce.job.hdfs-servers.token-renewal.exclude=" + dest_namenode

            cmd = ["hadoop", "distcp", token_renewal_exclude, "-atomic", src, destination]
        else:
            cmd = ["hadoop", "distcp", "-atomic", src, destination]

        _logger.debug("DISTCP command: " + " ".join(cmd))

        return self._subprocess_call(cmd) == 0

    def update_after_transfer(self, table_replication_id, destination_cluster_code, transfer_start_ts, transfer_end_ts):
        """
        Updates the table_replication_cluster row with details of the transfer.

        :param table_replication_id: The id of the parent table_replication row.
        :type table_replication_id: str
        :param destination_cluster_code: The cluster to which the data was transferred.
        :type destination_cluster_code: str
        :param transfer_start_ts: timestamp at which the transfer started
        :type transfer_start_ts: str
        :param transfer_end_ts: timestamp at which the transfer ended
        :type transfer_end_ts: str

        :return: true if the row was updated successfully.
        :rtype: bool
        """
        sql = """
UPDATE {0}.table_replication_cluster
SET    transfer_start_ts = {1},
       transfer_end_ts = {2}
WHERE  table_replication_id = {3}
AND    destination_cluster_code = {4}""".format(self._replication_db,
                                                _quote(transfer_start_ts),
                                                _quote(transfer_end_ts),
                                                _quote(table_replication_id),
                                                _quote(destination_cluster_code))

        return self._hive_warehouse_session.executeUpdate(sql)

    def run_import(self,
                   dataset,
                   table_replication_id,
                   hdfs_endpoint,
                   hive_connection_string,
                   destination_table,
                   partition_values):
        """
        Imports data from an HDFS location into a table in Hive.
        If the table is not paritioned, it will be truncated first as it must be empty for the import to succeed.
        Otherwise, the partition will be dropped (if it currently exists) before the import

        :param table_replication_id: The id of this replication operation.
        :type table_replication_id: str
        :param dataset: the dataset the table belongs to
        :type dataset: str
        :param hdfs_endpoint: the cluster's HDFS endpoint
        :type hdfs_endpoint: str
        :param hive_connection_string: connection string used to connect to the destination cluster
        :type hive_connection_string: str
        :param destination_table: the db-qualified name of the table that will receive the data.
        :type destination_table: str
        :param partition_values: the partition-spec for the partition to be loaded, if applicable
        :type partition_values: str
        :return: True if the beeline command that executes the import process completed successfully.
        """
        import_location = _generate_import_location(dataset, table_replication_id, self._export_env_dir, hdfs_endpoint)

        if partition_values:
            del_cmd = "ALTER TABLE {0} DROP IF EXISTS PARTITION ({1});".format(destination_table,
                                                                               partition_values)

        else:
            del_cmd = "TRUNCATE TABLE {0};".format(destination_table)

        import_cmd = "IMPORT TABLE {0} FROM '{1}';".format(
            destination_table,
            import_location)

        cmd = [
            "beeline",
            "-u", hive_connection_string,
            "--fastConnect=true",
            "--silent=true",
            "-e", del_cmd,
            "-e", import_cmd
        ]

        _logger.debug("Command line: \n" + " ".join(cmd) + "\n")

        try:
            output = self._subprocess_check_output(cmd, stderr=subprocess.STDOUT)

            _logger.debug("\n\n++++++\n" + output + "\n+++++++\n\n")

            if "FAILED" in output:
                return False
        except subprocess.CalledProcessError as e:
            _logger.error("Beeline failed:", exc_info=e)
            _logger.error("***" + e.output)
            return False

        return True

    def update_after_import(self, table_replication_id, destination_cluster_code, import_start_ts, import_end_ts):
        """
        Updates the table_replication_cluster row with details of the import.

        :param table_replication_id: The id of the parent table_replication row.
        :type table_replication_id: str
        :param destination_cluster_code: The cluster to which the data was importred.
        :type destination_cluster_code: str
        :param import_start_ts: timestamp at which the import started
        :type import_start_ts: str
        :param import_end_ts: timestamp at which the import ended
        :type import_end_ts: str

        :return: true if the row was updated successfully.
        :rtype: bool
        """
        sql = """
    UPDATE {0}.table_replication_cluster
    SET    import_start_ts = {1},
           import_end_ts = {2}
    WHERE  table_replication_id = {3}
    AND    destination_cluster_code = {4}""".format(self._replication_db,
                                                    _quote(import_start_ts),
                                                    _quote(import_end_ts),
                                                    _quote(table_replication_id),
                                                    _quote(destination_cluster_code))

        return self._hive_warehouse_session.executeUpdate(sql)

    def cleanup_after_import(self, dataset, table_replication_id, hdfs_endpoint):
        """
        Deletes the import folder once the import process has been successful.
        :param self: the current instance
        :param dataset: name of the dataset being processed
        :param table_replication_id: id of the replication being processed
        :param hdfs_endpoint: the endpoint of the cluster being cleaned up
        :return: True if the folder was deleted successfully.
        """
        import_folder = _generate_import_location(dataset, table_replication_id,self._export_env_dir, hdfs_endpoint)

        return remove_file_from_hdfs(import_folder)

    def _send_email(self, notification_recipients, subject, message):
        """
        Sends an email if an email server has been configured.
        :param notification_recipients: list of recipients' email addresses
        :type notification_recipients: list[basestr]
        :param subject: The subject of the message.
        :type subject: basestring
        :param message: The body of the message.
        :type message: basestring
        """
        if self._email_server_address:
            address, port = self._email_server_address.split(":")
            server = emailer.create_email_connection(address, port)
            emailer.send_email("data-replication.noreply@bankofengland.co.uk",
                               notification_recipients,
                               server,
                               subject,
                               message)
        else:
            _logger.debug("No email server is configured")

    def send_notifications(self,
                           notification_recipients,
                           destination_table_name,
                           destination_cluster_code,
                           partition_values):
        """
        Sends notification emails to interested parties.
        :param notification_recipients: semicolon-delimited list of recipients
        :type notification_recipients: List[str]
        :param destination_table_name: name of the table that received the imported data
        :type destination_table_name: str
        :param destination_cluster_code: the cluster that the data was replicated to
        :type destination_cluster_code: str
        :param partition_values: partition keys for the exported data
        :type partition_values: str
        """
        _state_logger.info("Sending email notifications of successful imports")

        subject = "Data Replication Complete"

        message = "New data has been replicated to {0} in the {1} cluster.".format(
            destination_table_name, destination_cluster_code)

        if partition_values:
            message = message + "\nThe partition details are: {}\n".format(partition_values)

        _logger.debug("Email message to {0}: {1}".format(notification_recipients, message))

        self._send_email(notification_recipients, subject, message)

        return True

    def send_error_notifications(self, error_notification_recipients, tr_id, stage_name):
        """Sends an """
        _logger.debug("sending error notification")

        subject = "Data Replication Failure"

        message = "Data Replication {0} has failed at the {1} stage. ".format(tr_id, stage_name)

        self._send_email(error_notification_recipients, subject, message)

        return True

    def cleanup_exported_data(self, dataset=None):
        """
        :return:
        """
        _state_logger.info("Cleaning up exported data")

        export_dir = _generate_export_location(dataset, "", self._export_env_dir)

        if dataset:
            exports = list_folder(export_dir)
        else:
            dataset_exports = list_folder(export_dir)

            exports = itertools.chain(*[list_folder(x.name)
                                        for x in dataset_exports
                                        if x.permissions.startswith("d")])

        exported_ids = [x.name.split('/')[-1] for x in exports]

        _logger.debug("Exported ids: " + ",".join(exported_ids))

        trc = self._hive_warehouse_session.table(self._replication_db + ".table_replication_cluster")

        trc = trc.filter(trc.table_replication_id.isin(exported_ids))

        replication_results = trc.collect()

        for exported_id in exported_ids:
            # if there are any entries in table_replication_cluster for this id, that
            # haven't been successfully transferred, we can't clear this up yet.
            row = utils_collections.first_or_default(
                lambda x: x["table_replication_id"] == exported_id and x["transfer_end_ts"] is None,
                replication_results)

            if row:
                cluster_code = row["destination_cluster_code"]

                _logger.info("Export {} has not been transferred to {} so cannot be deleted".format(
                    exported_id, cluster_code))

                continue
            else:
                _logger.info("Export {} has been transferred to all destination clusters so can be deleted".format(
                    exported_id))

                export_dir = _generate_export_location(dataset, exported_id, self._export_env_dir)

                # Files are owned by Hive, so run beeline and shell out from there to run
                # with the right permissions.
                cmd = "INSERT OVERWRITE DIRECTORY '{0}' SELECT 'done';".format(export_dir)

                if not self._hive_warehouse_session.executeUpdate(cmd):
                    _logger.error("Could not clean up export directory: " + export_dir)

        _state_logger.info("Clean up complete.")

        return True


class DataReplicator(object):
    _environments = {
        'unittest': ('unittest', None, 'unit'),
        'local': ('boe_dev_replication_management', None, 'dev'),
        'dev': ('boe_dev_replication_management', 'dhp-ll-mai0001.dh.boe.bankofengland.co.uk:25', 'dev'),
        'sys': ('boe_sys_replication_management', "dhp-ll-mai0001.dh.boe.bankofengland.co.uk:25", 'sys'),
        'uat': ('boe_uat_replication_management', 'dhp-ll-mai0001.dh.boe.bankofengland.co.uk:25', 'uat'),
        'liv': ('boe_liv_replication_management', 'dhp-ll-mai0001.dh.boe.bankofengland.co.uk:25', 'live')
    }

    def __init__(self, env, hive_warehouse_session, repl_io=None):
        """
        Initializes a new instance of the DataReplicator class
        :param env: the environment code of the current in which the code is currently running
        :type env: basestring
        :param hive_warehouse_session: the connection to Hive
        :type hive_warehouse_session: HiveWarehouseSessionImpl
        :param repl_io: for unittesting only, explicitly specify the a test-
        double that will be used in place of the normal ReplicationIO class.
        """
        self._environment = env

        replication_db, email_server_address, export_env_dir = self._environments[env]

        if env == 'unittest' and repl_io:
            self._repl_io = repl_io
        else:
            self._repl_io = ReplicationIO(hive_warehouse_session, replication_db, email_server_address, export_env_dir)

        self.export_env_dir = export_env_dir

    def create_table_replication(self, table_name, partition_keys):
        """
        Sets up the data on the table_replication and table_replication_cluster tables to drive the replication process.

        :param self: the current instance
        :param table_name: db-qualified name of the table to be replicated
        :type table_name: str
        :param partition_keys: the partition keys for this table, or None if the table is unpartitioned
        :type: List[Dict]
        :return: True if everything was created successfully
        :rtype: bool
        """

        def validate_arguments():
            if table_name is None:
                raise ValueError("table_name not specified.")
            if len(table_name.split('.')) != 2:
                raise ValueError("table_name must be in format db_name.table")
            if partition_keys:
                if not isinstance(partition_keys, list):
                    raise ValueError("partition_keys must be a list")
                if not all(isinstance(x, dict) or isinstance(x, Row) for x in partition_keys):
                    raise ValueError("elements of partition_keys must be dicts")

        validate_arguments()

        _state_logger.info("Creating Replication data for: " + table_name)

        _logger.info("create_table_replication for " + table_name)

        src_table = self._repl_io.get_replication_data_for_table(table_name)

        if not src_table:
            _logger.info("{0} does not need to be replicated".format(table_name))
            return True

        table_replication_data = self._format_ids_partition_clauses(table_name, partition_keys)

        destinations = [(dest["cluster_code"], dest["table_name"]) for dest in src_table["destinations"]]

        table_replication_cluster_data = [(row_id, cluster_code, destination_table_name)
                                          for (row_id, _) in table_replication_data
                                          for (cluster_code, destination_table_name) in destinations]

        if self._repl_io.create_table_replication_entries(src_table["table_name"],
                                                          table_replication_data,
                                                          table_replication_cluster_data):
            _logger.info("Added new records to table_replication and table_replication_cluster")

            return True
        else:
            _logger.error("Could not add records to table_replication and table_replication_cluster")

            return False

    def _format_ids_partition_clauses(self, table_name, partition_keys):
        """
        Generates the Id values for new entries on `table_replication` and formats the
        partition keys.

        :param table_name: the db-qualified name of the table
        :param partition_keys: list dictionaries specifying the partitions being replicated.
        :return: list of pairs of (uuid, string) containing the id of the new row that will be
                inserted

        """
        # need to retrieve the proper sequence of partition keys
        if not partition_keys:
            return [(uuid.uuid4().hex, None)]

        (db, table) = table_name.split(".", 2)

        partition_cols = self._repl_io.get_table_partitions(db, table)

        _logger.debug("Partition columns: " + str(partition_cols))

        def needs_quotes(x):
            return x in ["string", "date", "datetime", "timestamp", "char", "varchar"]

        pcols = [(c[0], u"'" if needs_quotes(c[1]) else u'') for c in partition_cols]

        return [
            (uuid.uuid4().hex,
             ",".join("{0}={1}{2}{1}".format(c[0], c[1], p[c[0]]) for c in pcols))
            for p in partition_keys
        ]

    def _process_outstanding_exports(self, dataset, partition_values=None):
        """
        Identifies any outstanding table_replication records that have not been exported yet, and exports them.
        """
        outstanding_exports = self._repl_io.get_outstanding_exports(dataset, partition_values)

        for row in outstanding_exports:
            table_replication_id = row["table_replication_id"]

            row_dataset = row["dataset"]

            src_table_name = row["source_table_name"]

            partition_values = row["partition_values"]

            error_notification_recipients = row["error_notification_recipients"]

            export_location = _generate_export_location(row_dataset, table_replication_id, self.export_env_dir)

            _logger.info("Exporting {} PARTITION ({})".format(src_table_name, partition_values or "*"))

            if self._repl_io.run_export(src_table_name,
                                        table_replication_id,
                                        partition_values,
                                        export_location):
                _logger.info("Export successful")
            else:
                _logger.info("Export failed")

                self._repl_io.send_error_notifications(error_notification_recipients,
                                                       table_replication_id,
                                                       "EXPORT")

                return False
        return True

    def _process_outstanding_transfers(self, dataset):
        """
        Identifies any exported data that has not been transferred to its destination cluster, and transfers them.
        :param self: the current instance

        """
        outstanding_transfers = self._repl_io.get_outstanding_transfers(dataset)

        for tfr in outstanding_transfers:
            table_replication_id = tfr["table_replication_id"]

            destination_cluster_code = tfr["destination_cluster_code"]

            destination_hdfs_endpoint = tfr["hdfs_endpoint"]

            tfr_dataset = tfr["dataset"]

            error_notification_recipients = tfr["error_notification_recipients"]

            src = _generate_export_location(tfr_dataset, table_replication_id, self.export_env_dir)

            dest = _generate_import_location(tfr_dataset, table_replication_id,self.export_env_dir, destination_hdfs_endpoint)

            transfer_start_ts = _current_timestamp()

            _logger.info("Transferring data for table_replication_id = {0} to cluster {1}".format(
                table_replication_id,
                destination_cluster_code))

            if self._repl_io.run_transfer(src, dest):

                _logger.info("transfer completed")

                transfer_end_ts = _current_timestamp()

                if self._repl_io.update_after_transfer(table_replication_id,
                                                       destination_cluster_code,
                                                       transfer_start_ts,
                                                       transfer_end_ts):
                    _logger.debug("Updated table_replication_cluster")
                else:
                    _logger.error("Update of table_replication_cluster failed")
            else:
                _logger.error("transfer failed")

                self._repl_io.send_error_notifications(error_notification_recipients,
                                                       table_replication_id,
                                                       "TRANSFER")

        return True

    def _process_outstanding_imports(self, dataset, partition_values=None):
        """
        Identifies any transferred data that has not yet been imported into Hive, and imports it.
        :param self: the current instance
        """
        outstanding_imports = self._repl_io.get_outstanding_imports(dataset, partition_values)

        all_succeeded = True

        for imp in outstanding_imports:
            table_replication_id = imp["table_replication_id"]

            destination_cluster_code = imp["destination_cluster_code"]

            destination_table_name = imp["destination_table_name"]

            notification_recipients = imp["notification_recipients"]

            error_notification_recipients = imp["error_notification_recipients"]

            hdfs_endpoint = imp["hdfs_endpoint"]

            hive_connection_string = imp["hive_connection_string"]

            partition_values = imp["partition_values"]

            imp_dataset = imp["dataset"]

            import_start_ts = _current_timestamp()

            _logger.info("Importing data for replication {} into {}@{}".format(table_replication_id,
                                                                               destination_table_name,
                                                                               destination_cluster_code))

            if self._repl_io.run_import(imp_dataset,
                                        table_replication_id,
                                        hdfs_endpoint,
                                        hive_connection_string,
                                        destination_table_name,
                                        partition_values):

                _logger.info("Import successful")

                if self._repl_io.update_after_import(table_replication_id,
                                                     destination_cluster_code,
                                                     import_start_ts,
                                                     _current_timestamp()):
                    _logger.debug("Updated table_replication_cluster following import")
                else:
                    _logger.error("Update of table_replication_cluster failed for {}/{}".format(
                        table_replication_id, destination_cluster_code))

                if notification_recipients:
                    _logger.info("Sending notification emails")

                    if self._repl_io.send_notifications(notification_recipients,
                                                        destination_table_name,
                                                        destination_cluster_code,
                                                        partition_values):
                        _logger.info("Emails sent")
                    else:
                        _logger.error("Emails could not be sent")

                self._repl_io.cleanup_after_import(dataset, table_replication_id, hdfs_endpoint)
            else:
                all_succeeded = False

                self._repl_io.send_error_notifications(error_notification_recipients,
                                                       table_replication_id,
                                                       "IMPORT")

        return all_succeeded

    def process_outstanding_replications(self, dataset=None, partition_values=None):
        """
        Processes all outstanding replications, at whatever stage.

        :param self: the current instance
        :param dataset: If specified, restricts the processing to those replications belonging to the specified dataset
        (e.g. TR, CSDR etc.)
        :type dataset: basestring
        :param partition_values: partition value as basestring
        :return: True if everything was successfully replicated; otherwise False.
        :rtype: bool
        """
        try:
            _state_logger.info("Checking for outstanding exports")

            success = self._process_outstanding_exports(dataset, partition_values)

            if success:
                _state_logger.info("Checking for outstanding transfers")

                success = self._process_outstanding_transfers(dataset)

            if success:
                _state_logger.info("Checking for outstanding imports")

                success = self._process_outstanding_imports(dataset, partition_values)

            if success:
                _state_logger.info("all done")
            else:
                _state_logger.error("Replication process failed.")

            _state_logger.info("cleaning up any completed replications")

            success_cleanup = self._repl_io.cleanup_exported_data(dataset)

            if success_cleanup:
                _state_logger.info("Clean up completed")
            else:
                _state_logger.error("Clean up failed")

            return success
        except Exception as e:
            _logger.error(e)

            return False
