import os
import datetime
import subprocess
from subprocess import Popen
from etl_framework.common.utils.app_logger import get_logger
from etl_framework.common.data_access.utils_hive import get_hive_properties
from etl_framework.common.constants.hdfs_constants import hdfs, dfs, copy_file, move_file, move_from_local, \
    rm_flag, recursive_flag, ls_directory_flag, test_flag, e_flag, make_directory_flag, touchz_flag, \
    p_flag, z_flag, append_to_file_flag, webhdfs_flag, count_flag

class_logger = get_logger("BOE-ShellInterface")


def _create_hdfs_command(commands, location):
    """
    Method that generates hdfs shell commands given a list of commands and a fully qualified location.

    - :param commands: The list of commands, like ["-rm", "-R"].
    - :param location: The fully qualified path to the hdfs location.
    - :return: The hdfs command.
    """
    return [hdfs, dfs] + commands + [location]


def _create_absolute_hdfs_path(hdfs_type, host, port, directory, database, table, partition=None):
    """
    Creates a fully qualified path to a Hive table, up to a partition level.
    Partition should be a list of pairs of the following form: [(col, val)].

    - :param hdfs_type: Type of hdfs, either hdfs or webhdfs.
    - :param host: The host name or ip of hdfs.
    - :param port: The port where the hdfs service is running.
    - :param directory: The directory in hdfs.
    - :param database: The database name inside the directory.
    - :param table: The table name.
    - :param partition: The partition or partitions of the table as list of tuples like [(partition_name, partition_value)]
    - :return: The fully qualified path.
    """
    class_logger.info("Generating fully qualified path to a Hive table")
    if not partition:
        partition = []

    if '.db' not in database:
        database = "%s.db" % database

    partition = [("%s=%s" % (col, val)) for col, val in partition]

    base = os.path.join(hdfs_type + '://', host + ':' + port)
    fully_qualified_path = os.path.join(base, directory, database, table, *partition).replace('\\', '/')
    class_logger.debug("Fully qualified path is %s" % fully_qualified_path)
    return fully_qualified_path


def execute_terminal_command(commands=[]):
    """
    Generic method to run unix commands. Methods under the module shell scripter, should use this method to execute the
    commands.
    Returns the exit code, stdout and stderr

    - :param commands: The list of command and arguments to execute.
    """
    class_logger.debug("> %s" % " ".join(commands))

    try:
        proc = subprocess.Popen(commands, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        s_output, s_err = proc.communicate()
        s_return = proc.returncode
        class_logger.debug("Return Code: '%s'" % str(s_return))

    except Exception as e:
        class_logger.error("OS Error '%s'" % str(e))

    return s_return, s_output, s_err


def run_multiple_shell_commands(list_of_commands):
    """
    Method that runs a list of shell commands.

    - :param list_of_commands: The list of shell commands
    - :return: A list of tuples with the command and a boolean showing success or not.
    """
    class_logger.debug("Executing list of shell commands - %s" % list_of_commands)
    return map(lambda command: (" ".join(command), execute_terminal_command(commands=command)), list_of_commands)


def get_hdfs_file_contents(hdfs_file_location):
    """
    Method that returns the contents of a file that is in HDFS.

    - :param hdfs_file_location: The file in hdfs.
    - :return: The file contents.
    """
    class_logger.debug("Getting input_file" + hdfs_file_location + " contents")
    show_file_contents = "-cat"
    return Popen([hdfs, dfs, show_file_contents, hdfs_file_location], stdout=subprocess.PIPE,
                 stderr=subprocess.PIPE).stdout.read()


def remove_file_from_hdfs(hdfs_file_location):
    """
    Method to remove file from HDFS.

    - :param hdfs_file_location: The file in hdfs.
    - :return: True if the file was removed, False if not.
    """
    class_logger.info("Removing " + hdfs_file_location + " from hdfs")

    return execute_terminal_command(commands=[hdfs, dfs, rm_flag, hdfs_file_location])


def check_hdfs_directory_exists(hdfs_directory_location):
    """
    Method that checks if an HDFS directory exists.

    - :param hdfs_directory_location: The path to the hdfs directory.
    - :return: True if the directory exists, False if not
    """
    class_logger.debug("Checking if " + hdfs_directory_location + " exists")
    return execute_terminal_command(commands=[hdfs, dfs, ls_directory_flag, hdfs_directory_location])


def move_hdfs_file_to_hdfs_location(hdfs_file_location, hdfs_directory_location):
    """
    Method that moves the input file to an hdfs directory only if it exists.

    - :param hdfs_file_location: The file to move.
    - :param hdfs_directory_location: The path of hdfs directory.
    - :return: True if the file was moved, False if not.
    """
    class_logger.debug("Move file " + hdfs_file_location + " to hdfs if " + hdfs_directory_location + " exists")
    return execute_terminal_command(
        commands=[hdfs, dfs, move_file, hdfs_file_location, hdfs_directory_location]) if check_hdfs_directory_exists(
        hdfs_directory_location) else 1


def move_local_file_to_hdfs_location(local_file_location, hdfs_directory_location):
    """
    Method that moves a file from local file system to hdfs if the hdfs_directory exists.

    - :param local_file_location: The file that was received by the application as an argument.
    - :param hdfs_directory_location: The path of hdfs directory.
    - :return: True if the file was moved, False if not.
    """
    class_logger.debug("Move local file - %s - to hdfs directory - %s" % (local_file_location, hdfs_directory_location))
    return execute_terminal_command(
        commands=[hdfs, dfs, move_from_local, local_file_location, hdfs_directory_location]) \
        if check_hdfs_directory_exists(hdfs_directory_location) else 1


def check_hdfs_file_exists(hdfs_file_location):
    """
    Method to check if an hdfs file exists.

    - :param hdfs_file_location: The path to the HDFS file.
    - :return: True if the file exists, False if not.
    """
    class_logger.debug("Checking if hdfs file -  %s - exists" % hdfs_file_location)
    return execute_terminal_command(commands=[hdfs, dfs, test_flag, e_flag, hdfs_file_location])


def create_empty_hdfs_file(hdfs_file_location):
    """
    Method to create an empty HDFS file in the specified path. It returns true if the file exists, therefore its
    directory and name were created.

    - :param hdfs_file_location: Path to the empty HDFS file.
    - :return: True if the file exists (was created) False if not.
    """
    class_logger.debug("Creating empty hdfs file in %s" % hdfs_file_location)
    execute_terminal_command(commands=[hdfs, dfs, make_directory_flag, os.path.dirname(hdfs_file_location)])
    execute_terminal_command(commands=[hdfs, dfs, touchz_flag, hdfs_file_location])
    return check_hdfs_file_exists(hdfs_file_location=hdfs_file_location)


def retrieve_application_log_file_from_yarn_logs(application_id, local_directory_location, file_name=None):
    """
    Method that generates a log file managed by the Yarn service of 'applicationId'.

    - :param application_id: The spark application id
    - :param local_directory_location: The file destination directory.
    - :param file_name: (Optional) if not provided one will be created with the current date.
    - :return: A tuple with the fully qualified path of the filename and the command that was executed.
    """
    yarn_filename = os.path.join(local_directory_location,
                                 file_name if bool(file_name) else 'yarn-logs_' + datetime.datetime.now().strftime(
                                     '%Y-%m-%d_%H-%M-%S') + '.log')

    yarn_cmd = ['yarn', 'logs', '-applicationId', application_id, '>>', yarn_filename]

    class_logger.info("Getting logs from yarn for application ID '%s'" % application_id)
    class_logger.debug("Running command %s" % " ".join(yarn_cmd))

    execute_terminal_command(commands=yarn_cmd)

    return yarn_filename, yarn_cmd


def create_hdfs_directory(hdfs_directory_location):
    """
    Method to create a HDFS directory.
    The '-p' flag is used to create all of the in-between folders in case they do not exist.

    - :param hdfs_directory_location: The file in hdfs.
    - :return: True if the directory was created, False if not.
    """
    class_logger.info("Creating " + hdfs_directory_location + " in hdfs")
    return execute_terminal_command(commands=[hdfs, dfs, make_directory_flag, p_flag, hdfs_directory_location])


def remove_hdfs_directory(hdfs_directory_location):
    """
    Method to remove a HDFS directory.

    - :param hdfs_directory_location: The file in hdfs.
    - :return: True if the directory was created, False if not.
    """
    class_logger.info("Removing " + hdfs_directory_location + " in hdfs")
    return execute_terminal_command(commands=[hdfs, dfs, rm_flag, recursive_flag, hdfs_directory_location])


def copy_between_clusters(source_host, source_port, source_path, target_host, target_port, target_path,
                          database, table, partition=None, config=None):
    """
    Method that executes the command created by the method create_distcp_copy_between_clusters_absolute_cmd.

    - :param source_host: The host name or ip of the source hdfs.
    - :param source_port: The port where the source hdfs service is running.
    - :param source_path: The directory in the source hdfs.
    - :param target_host: The host name or ip of the target hdfs.
    - :param target_port: The port where the target hdfs service is running.
    - :param target_path: The directory in the target hdfs.
    - :param database: The database name inside the directory.
    - :param table: The table name.
    - :param partition: (optional) Partition(s) of the table as list of tuples like [(partition_name, partition_value)]
    - :param config: (optional) config to be added to the command.
    - :return: True if it was successful, False if not.
    """
    distcp_cmd = create_distcp_copy_between_clusters_absolute_cmd(source_host=source_host,
                                                                  source_port=source_port,
                                                                  source_path=source_path,
                                                                  target_host=target_host,
                                                                  target_port=target_port,
                                                                  target_path=target_path,
                                                                  database=database,
                                                                  table=table,
                                                                  partition=partition,
                                                                  config=config)
    class_logger.debug("Running distcp command - %s" % distcp_cmd)
    return execute_terminal_command(commands=distcp_cmd)


def check_if_hdfs_file_is_empty(hdfs_file_location):
    """
    This method checks if an hdfs file is empty.

    - :param hdfs_file_location: [String] Path of the file to check
    - :return: [Int] 0 if file is empty
    """
    class_logger.debug("Checking if file in %s is empty" % hdfs_file_location)
    return execute_terminal_command(commands=[hdfs, dfs, test_flag, z_flag, hdfs_file_location])


def check_if_hdfs_directory_is_empty(hdfs_directory_location):
    """
    This method checks if an hdfs directory is empty.

    - :param hdfs_directory_location: [String] Path of the directory to check
    - :return: [Int] 0 if directory is empty
    """
    class_logger.debug("Checking if file in %s is empty" % hdfs_directory_location)
    s_return, s_output, s_err = execute_terminal_command(commands=[hdfs, dfs, count_flag, hdfs_directory_location])
    return s_output.split()[1] == '0'


def append_local_file_contents_to_hdfs_file(local_file_location, hdfs_file_location):
    """
    This function take a local file (location) and writes it in append mode to an HDFS file.

    - :param hdfs_file_location: [String] The HDFS file to append in.
    - :param local_file_location: [String] The local file to append.
    - :return: return code on if success or not
    """

    class_logger.debug("Appending local file - %s to hdfs file - %s" % (local_file_location, hdfs_file_location))
    return execute_terminal_command(commands=[hdfs, dfs, append_to_file_flag, local_file_location, hdfs_file_location])


def create_make_hdfs_directory_absolute_cmd(host, port, path, database, table, partition=None, config=None):
    """
    Create a HDFS 'make directory' command.
    The '-p' flag is used to create all of the in-between folders in case they do not exist.

    - :param host: The host name or ip of hdfs.
    - :param port: The port where the hdfs service is running.
    - :param path: The directory in hdfs.
    - :param database: The database name inside the directory.
    - :param table: The table name.
    - :param partition: (Optional) Partition(s) of the table as list of tuples like [(partition_name, partition_value)]
    - :param config: (Optional) Config to be added to the hdfs command.
    - :return: The hdfs command.
    """
    class_logger.info("Creating make dir hdfs command")
    location = _create_absolute_hdfs_path(hdfs_type=hdfs,
                                          host=host,
                                          port=port,
                                          directory=path,
                                          database=database,
                                          table=table,
                                          partition=partition)
    cmd = _create_hdfs_command(commands=[make_directory_flag, p_flag], location=location)

    if config:
        cmd = cmd[0:1] + ['--config', config] + cmd[1:]

    class_logger.debug("Make dir hdfs command is %s" % cmd)
    return cmd


def create_remove_hdfs_directory_absolute_cmd(host, port, path, database, table, partition, config=None):
    """
    Create a HDFS 'remove directory' command.
    The '-R' flag is used to remove all underlying folders / files within the target destination path.

    - :param host: The host name or ip of hdfs.
    - :param port: The port where the hdfs service is running.
    - :param path: The directory in hdfs.
    - :param database: The database name inside the directory.
    - :param table: The table name.
    - :param partition: (Optional) Partition(s) of the table as list of tuples like [(partition_name, partition_value)]
    - :param config: (Optional) config to be added to the hdfs command.
    - :return: The hdfs command.
    """
    class_logger.info("Creating remove dir hdfs command")
    location = _create_absolute_hdfs_path(hdfs_type=hdfs,
                                          host=host,
                                          port=port,
                                          directory=path,
                                          database=database,
                                          table=table,
                                          partition=partition)
    cmd = _create_hdfs_command(commands=[rm_flag, recursive_flag], location=location)

    if config:
        cmd = cmd[0:1] + ['--config', config] + cmd[1:]

    class_logger.debug("Remove dir hdfs command is %s" % cmd)
    return cmd


def create_distcp_copy_between_clusters_absolute_cmd(source_host, source_port, source_path, target_host, target_port,
                                                     target_path, database, table, partition=None, config=None):
    """
    Creates a distcp command to move files between two clusters.
    DistCp is a tool used for large inter/intra-cluster copying.
    It uses MapReduce to effect its distribution, error handling and recovery, and reporting.
    It expands a list of files and directories into input to map tasks, each of which will copy a partition of the files
    specified in the source list.

    The tool exposes useful flags:
        -update is used to copy files from source that does not exist at the target or differ from the target version
        -overwrite overwrites target-files that exist at the target.

    - :param source_host: The host name or ip of the source hdfs.
    - :param source_port: The port where the source hdfs service is running.
    - :param source_path: The directory in the source hdfs.
    - :param target_host: The host name or ip of the target hdfs.
    - :param target_port: The port where the target hdfs service is running.
    - :param target_path: The directory in the target hdfs.
    - :param database: The database name inside the directory.
    - :param table: The table name.
    - :param partition: (Optional) Partition(s) of the table as list of tuples like [(partition_name, partition_value)]
    - :param config: (Optional) config to be added to the hdfs command.
    - :return: The hadoop distcp command.
    """
    class_logger.info("Creating distributed copy dir hdfs command")
    source_location = _create_absolute_hdfs_path(hdfs_type=webhdfs_flag,
                                                 host=source_host,
                                                 port=source_port,
                                                 directory=source_path,
                                                 database=database,
                                                 table=table,
                                                 partition=partition)

    target_location = _create_absolute_hdfs_path(hdfs_type=hdfs,
                                                 host=target_host,
                                                 port=target_port,
                                                 directory=target_path,
                                                 database=database,
                                                 table=table,
                                                 partition=partition)

    cmd = ['hadoop', 'distcp', '-D', 'ipc.client.fallback-to-simple-auth-allowed=true', '-overwrite', source_location,
           target_location]

    if config:
        cmd = cmd[0:1] + ['--config', config] + cmd[1:]

    class_logger.debug("Distributed copy dir hdfs command is %s" % cmd)
    return cmd


def create_beeline_runner_cmd(host, database, file_path, port=10000, principal='', usr=None, pwd=None):
    """
    Method to create a beeline command.
    Hive stores a list of partitions for each table in its metastore.
    If, however, new partitions are directly added to HDFS,
    the metastore (and hence Hive) will not be aware of these partitions unless the user runs
    either of below ways to add the newly add partitions.

    Hive Server 2 service port defaults to '10000'
    By default both the user name and password ane passed as empty strings
    (assumes other security scheme)

    - :param host: The ip or host name for the Hive service.
    - :param database: The Hive database to use.
    - :param file_path: The file with HQL statements to execute.
    - :param port: The port for the Hive service.
    - :param principal: The kerberos principal.
    - :param usr: Optional parameter that defines the username.
    - :param pwd: Optional parameter that defines the password.
    - :return: The complete beeline command.
    """
    class_logger.info("Creating beeline command")
    hive_path = 'jdbc:hive2://' + host + ':' + str(port) + '/' + database

    hive_path += ';principal=%s;auth=kerberos' % principal if principal else ""

    cmd = ['beeline', '-n', usr or '""', '-p', pwd or '""', '-u', '"' + hive_path + '"', '-f', file_path]
    class_logger.debug("Beeline command is %s" % cmd)
    return cmd


def create_recover_partitions_msck_cmd(database, table):
    """
    Method to create a recover partitions HQL statement.
    Hive stores a list of partitions for each table in its metastore.
    If, however, new partitions are directly added to HDFS (say by using hadoop fs -put command)
    or removed from HDFS, the metastore (and hence Hive)
    will not be aware of these changes to partition information unless the user runs
    ALTER TABLE table_name ADD/DROP PARTITION commands on each of the newly added or
    removed partitions, respectively.
    However, users can run a metastore check command with the repair table option:
    `MSCK [REPAIR] TABLE table_name [ADD/DROP/SYNC PARTITIONS];`

    - :param database: The Hive database to use.
    - :param table: The Hive table to use.
    - :return: The hql statement to recover partitions.
    """
    class_logger.info("Creating recover partitions statement")
    properties = get_hive_properties()
    cmd = properties + ['MSCK REPAIR TABLE %s.%s;' % (database, table)]
    class_logger.debug("Recover partitions statement is %s" % cmd)
    return cmd


def create_kerberos_init_cmd(keytab_path, principal):
    """
    Method to grab a valid kerberos ticket.

    - :param keytab_path: The path to the keytab.
    - :param principal: The kerberos principal.
    - :return: The shell command for doing a kinit.
    """
    class_logger.info("Grabbing a valid kerberos ticket")
    cmd = ["kinit", "-kt", keytab_path, principal]
    class_logger.debug("Kinit command is %s" % cmd)
    return cmd


def create_kerberos_destroy_cmd():
    """
    Method to destroys the active kerberos authorization tickets by overwriting
    and deleting the credentials cache that contains them.
    
    - :return: The shell command for destroying active kerberos authorization tickets.
    """
    class_logger.info("Destroying the active kerberos authorization tickets")
    cmd = ["kdestroy"]
    class_logger.debug("Kdestroy command is %s" % cmd)
    return cmd


def create_yarn_app_list_cmd(states):
    """
    Method that creates the command to list applications from the RM. Supports optional use of -appTypes to filter
    applications based on application type, and -appStates to filter applications
    based on application state.

    - :param states: A list of application states to list.
    - :return: The command to list the applications.
    """
    class_logger.info("Creating command to list yarn applications")
    states = ','.join([s.upper() for s in states])
    cmd = ['yarn', 'application', '-list', '-appStates'] + [states]
    class_logger.debug("List yarn applications command is %s" % cmd)
    return cmd
