import mock, os, shutil
from etl_framework.common.utils.shell_interface import execute_terminal_command, check_hdfs_file_exists, create_empty_hdfs_file, \
    retrieve_application_log_file_from_yarn_logs, check_if_hdfs_file_is_empty, check_hdfs_directory_exists, \
    append_local_file_contents_to_hdfs_file, get_hdfs_file_contents, run_multiple_shell_commands, \
    create_make_hdfs_directory_absolute_cmd, create_remove_hdfs_directory_absolute_cmd, \
    create_distcp_copy_between_clusters_absolute_cmd, create_beeline_runner_cmd, \
    create_recover_partitions_msck_cmd, create_kerberos_init_cmd, create_kerberos_destroy_cmd, \
    create_yarn_app_list_cmd, remove_file_from_hdfs, move_hdfs_file_to_hdfs_location, \
    move_local_file_to_hdfs_location, remove_hdfs_directory, create_hdfs_directory
from etl_framework.common.data_access.utils_hive import get_hive_properties
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars


class TestShellHDFSInterfacer(EtlFrameworkSparkTestCase):
    @classmethod
    def setUpClass(cls):
        define_extra_jars()
        cls.hdfs_file = "/tmp/test_user/test_file"
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", os.path.dirname(cls.hdfs_file)])

    @classmethod
    def tearDownClass(cls):
        execute_terminal_command(
            commands=["hdfs", "dfs", "-rm", "-r", "-skipTrash", os.path.dirname(cls.hdfs_file)])

    def test_execute_terminal_command_if_invalid_input_provided(self):
        self.assertRaises(Exception, execute_terminal_command,
                          commands=["hdfs_random", "dfs", "-mkdir", os.path.dirname(self.hdfs_file)])

    def test_execute_terminal_command_if_valid_input_provided(self):
        actual, _, _ = execute_terminal_command(commands=["uname"])
        expected = 0
        self.assertEqual(actual, expected)

    def test_remove_file_from_hdfs_when_file_exists(self):
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", os.path.dirname(self.hdfs_file)])
        hdfs_file_name = self.hdfs_file + "_file_to_be_removed"
        execute_terminal_command(commands=["hdfs", "dfs", "-touchz", hdfs_file_name])
        actual, _, _ = remove_file_from_hdfs(hdfs_file_name)
        expected = 0
        self.assertEqual(actual, expected)

    def test_remove_file_from_hdfs_when_file_doesnt_exist(self):
        hdfs_file_name = self.hdfs_file + "_never_existed"
        actual, _, _ = remove_file_from_hdfs(hdfs_file_name)
        expected = 1
        self.assertEqual(actual, expected)

    def test_move_hdfs_file_to_hdfs_location_when_file_and_directory_exist(self):
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", os.path.dirname(self.hdfs_file)])
        hdfs_file_name = self.hdfs_file + "_file_to_be_moved"
        execute_terminal_command(commands=["hdfs", "dfs", "-touchz", hdfs_file_name])
        moved_to_location = "/tmp/test_user/move_location_for_test"
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", moved_to_location])
        actual, _, _ = move_hdfs_file_to_hdfs_location(hdfs_file_name, moved_to_location)
        expected = 0
        self.assertEqual(actual, expected)

    def test_move_hdfs_file_to_hdfs_location_when_file_doesnt_exist(self):
        hdfs_file_name = self.hdfs_file + "_file_to_be_moved"
        moved_to_location = "/tmp/test_user/move_location_for_test"
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", moved_to_location])
        actual, _, _ = move_hdfs_file_to_hdfs_location(hdfs_file_name, moved_to_location)
        expected = 1
        self.assertEqual(actual, expected)

    def test_move_local_file_to_hdfs_location_when_file_and_directory_exist(self):
        local_file = os.path.join(os.path.dirname(__file__), "resources/shell_interface/test_file_not_empty")
        shutil.copy(local_file, local_file + "_for_moving")
        local_file = os.path.join(os.path.dirname(__file__), "resources/shell_interface/test_file_not_empty_for_moving")
        moved_to_location = "/tmp/move_location_for_local_file_test/"
        execute_terminal_command(commands=["hdfs", "dfs", "-rm", "-R", moved_to_location])
        execute_terminal_command(commands=["hdfs", "dfs", "-mkdir", moved_to_location])
        actual, a2, a3 = move_local_file_to_hdfs_location(local_file, moved_to_location)
        expected = 0
        self.assertEqual(expected, actual)

    def test_remove_hdfs_directory_when_directory_exists(self):
        location_to_be_removed = "/tmp/location_to_be_removed/"
        execute_terminal_command(commands=["hdfs", "dfs", "-mkdir", location_to_be_removed])
        actual, _, _ = remove_hdfs_directory(location_to_be_removed)
        expected = 0
        self.assertEqual(expected, actual)

    def test_remove_hdfs_directory_when_directory_doesnt_exist(self):
        location_to_be_removed = "/tmp/location_to_be_removed_doesnt_exist/"
        actual, _, _ = remove_hdfs_directory(location_to_be_removed)
        expected = 1
        self.assertEqual(expected, actual)

    def test_remove_hdfs_directory_when_directory_exists_and_recursive(self):
        location_to_be_removed = "/tmp/location_to_be_removed/"
        location_to_be_removed_recursive = "/tmp/location_to_be_removed/second_location/"
        execute_terminal_command(commands=["hdfs", "dfs", "-mkdir", location_to_be_removed])
        execute_terminal_command(commands=["hdfs", "dfs", "-mkdir", location_to_be_removed_recursive])
        actual, _, _ = remove_hdfs_directory(location_to_be_removed)
        expected = 0
        self.assertEqual(expected, actual)

    def test_move_local_file_to_hdfs_location_when_file_doesnt_exist(self):
        local_file_name = "resources/file_doesnt_exist/fake_file.txt"
        moved_to_location = "/tmp/test_user/move_location_for_local_file_test"
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", moved_to_location])
        actual, _, _ = move_local_file_to_hdfs_location(local_file_name, moved_to_location)
        expected = 1
        self.assertEqual(actual, expected)

    def test_if_hdfs_file_exists_given_non_existent_hdfs_file_path_should_return_false(self):
        actual, _, _ = check_hdfs_file_exists(hdfs_file_location=self.hdfs_file + "_1")
        expected = 1
        self.assertEqual(actual, expected)

    def test_if_hdfs_file_exists_given_existent_hdfs_file_path_should_return_true(self):
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", os.path.dirname(self.hdfs_file)])
        hdfs_file_name = self.hdfs_file + "_2"
        execute_terminal_command(commands=["hdfs", "dfs", "-touchz", hdfs_file_name])
        actual = check_hdfs_file_exists(hdfs_file_location=hdfs_file_name)
        self.assertTrue(actual)

    def test_if_create_hdfs_file_given_non_existent_hdfs_file_path_should_return_true(self):
        actual = create_empty_hdfs_file(self.hdfs_file + "_3")
        self.assertTrue(actual)

    def test_generate_log_file_from_yarn_logs_given_application_id_log_location_and_file_name_should_create_file(self):
        with mock.patch("etl_framework.common.utils.shell_interface.execute_terminal_command", return_value=True):
            local_directory = os.path.join(os.path.abspath(os.path.dirname(__file__)),
                                           "resources/shell_hdfs_interfacer")
            file_name = "test_yarn.log"
            actual = retrieve_application_log_file_from_yarn_logs(application_id="1",
                                                                  local_directory_location=local_directory,
                                                                  file_name=file_name)
            expected_file_path = os.path.join(local_directory, file_name)
            expected = (expected_file_path, ['yarn', 'logs', '-applicationId', '1', '>>', expected_file_path])
        self.assertEquals(expected, actual)

    def test_check_file_is_empty_given_an_empty_file_should_return_true(self):
        hdfs_file_name = self.hdfs_file + "_4"
        hdfs_directory = os.path.dirname(hdfs_file_name)
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", hdfs_directory]) if not check_hdfs_directory_exists(
            hdfs_directory_location=hdfs_directory) else None
        execute_terminal_command(commands=["hdfs", "dfs", "-touchz", hdfs_file_name])
        actual = check_if_hdfs_file_is_empty(hdfs_file_location=hdfs_file_name)
        self.assertTrue(actual)

    def test_check_file_is_empty_given_a_non_empty_file_should_return_false(self):
        hdfs_directory = os.path.dirname(self.hdfs_file)
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", hdfs_directory]) if not check_hdfs_directory_exists(
            hdfs_directory_location=hdfs_directory) else None
        hdfs_file_name = "test_file_not_empty"
        execute_terminal_command(commands=["hdfs", "dfs", "-put",
                                           os.path.join(os.path.dirname(__file__),
                                                        "resources/shell_interface/%s" % hdfs_file_name),
                                           hdfs_file_name])
        actual, _, _ = check_if_hdfs_file_is_empty(hdfs_file_location=hdfs_file_name)
        expected = 1
        self.assertEquals(actual, expected)

    def test_append_to_hdfs_file_given_a_non_existing_hdfs_file_should_return_false(self):
        actual, _, _ = append_local_file_contents_to_hdfs_file(local_file_location="test",
                                                               hdfs_file_location=self.hdfs_file + "_non_existent")
        expected = 1
        self.assertEquals(actual, expected)

    def test_append_to_hdfs_file_given_an_existing_hdfs_file_should_append_to_file(self):
        hdfs_file_name = self.hdfs_file + "_5"
        hdfs_directory = os.path.dirname(hdfs_file_name)
        execute_terminal_command(
            commands=["hdfs", "dfs", "-mkdir", hdfs_directory]) if not check_hdfs_directory_exists(
            hdfs_directory_location=hdfs_directory) else None
        execute_terminal_command(commands=["hdfs", "dfs", "-touchz", hdfs_file_name])
        local_file = os.path.join(os.path.dirname(__file__), "resources/shell_interface/test_file_not_empty")
        append_local_file_contents_to_hdfs_file(local_file_location=local_file, hdfs_file_location=hdfs_file_name)
        actual = get_hdfs_file_contents(hdfs_file_location=hdfs_file_name)
        expected = os.path.basename(local_file)
        self.assertEquals(expected, actual)

    def test_run_list_of_shell_commands_given_a_list_with_a_command_to_create_a_file_should_create_it(self):
        directory = os.path.join(os.path.join(os.path.dirname(__file__)), "resources/touched_file.txt")
        run_multiple_shell_commands(list_of_commands=[["touch", directory]])
        actual = os.path.exists(directory)
        self.assertTrue(actual)
        os.remove(directory)

    def test_create_hdfs_directory_when_directory_doesnt_exist(self):
        directory_to_be_created = "/tmp/test_user/new_directory_to_be_created"
        actual, _, _ = create_hdfs_directory(directory_to_be_created)
        expected = 0
        self.assertEquals(expected, actual)

    def test_make_directory_cmd(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'

        actual = create_make_hdfs_directory_absolute_cmd(host, port, path, database, table)
        expected = "hdfs dfs -mkdir -p hdfs://10.0.0.0:8882/hive/warehouse/database.db/table"

        self.assertEqual(expected.split(" "), actual)

    def test_make_directory_cmd_overwrite_config(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'
        config = '/home/bedrock'

        actual = create_make_hdfs_directory_absolute_cmd(host, port, path, database, table, config=config)
        expected = "hdfs --config /home/bedrock dfs -mkdir -p hdfs://10.0.0.0:8882/hive/warehouse/database.db/table"
        self.assertEqual(expected.split(" "), actual)

    def test_make_directory_cmd_with_simple_partition(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'
        partition = [
            ('date', '2018-01-01')
        ]

        actual = create_make_hdfs_directory_absolute_cmd(host, port, path, database, table, partition)
        expected = "hdfs dfs -mkdir -p hdfs://10.0.0.0:8882/hive/warehouse/database.db/table/date=2018-01-01"

        self.assertEqual(expected.split(" "), actual)

    def test_make_directory_cmd_with_nested_partition(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'
        partition = [
            ('date', '2018-01-01'),
            ('country', 'PT')
        ]

        actual = create_make_hdfs_directory_absolute_cmd(host, port, path, database, table, partition)
        expected = "hdfs dfs -mkdir -p hdfs://10.0.0.0:8882/hive/warehouse/database.db/table/date=2018-01-01/country=PT"

        self.assertEqual(expected.split(" "), actual)

    def test_remove_directory_cmd_with_simple_partition(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'
        partition = [
            ('date', '2018-01-01')
        ]

        actual = create_remove_hdfs_directory_absolute_cmd(host, port, path, database, table, partition)
        expected = "hdfs dfs -rm -R hdfs://10.0.0.0:8882/hive/warehouse/database.db/table/date=2018-01-01"

        self.assertEqual(expected.split(" "), actual)

    def test_remove_directory_cmd_with_nested_partition(self):
        database = 'database'
        table = 'table'
        host = '10.0.0.0'
        port = '8882'
        path = 'hive/warehouse'
        partition = [
            ('date', '2018-01-01'),
            ('country', 'PT')
        ]

        actual = create_remove_hdfs_directory_absolute_cmd(host, port, path, database, table, partition)
        expected = "hdfs dfs -rm -R hdfs://10.0.0.0:8882/hive/warehouse/database.db/table/date=2018-01-01/country=PT"

        self.assertEqual(expected.split(" "), actual)

    def test_distcp_cmd(self):
        source_host = '10.0.0.0'
        source_port = '8882'
        source_path = 'apps/hive/warehouse'
        target_host = '10.1.1.1'
        target_port = '8999'
        target_path = 'hive/warehouse'
        database = 'database'
        table = 'table'

        actual = create_distcp_copy_between_clusters_absolute_cmd(source_host, source_port, source_path, target_host, target_port,
                                                  target_path, database, table)
        expected = "hadoop distcp -D ipc.client.fallback-to-simple-auth-allowed=true -overwrite webhdfs://10.0.0.0:8882/apps/hive/warehouse/database.db/table hdfs://10.1.1.1:8999/hive/warehouse/database.db/table"

        self.assertEqual(expected.split(" "), actual)

    def test_distcp_cmd_with_nested_partitions(self):
        source_host = '10.0.0.0'
        source_port = '8882'
        source_path = 'apps/hive/warehouse'
        target_host = '10.1.1.1'
        target_port = '8999'
        target_path = 'hive/warehouse'
        database = 'database'
        table = 'table'
        partition = [
            ('date', '2018-01-01'),
            ('country', 'PT')
        ]

        actual = create_distcp_copy_between_clusters_absolute_cmd(source_host, source_port, source_path, target_host, target_port,
                                                  target_path, database, table, partition)
        expected = 'hadoop distcp -D ipc.client.fallback-to-simple-auth-allowed=true -overwrite webhdfs://10.0.0.0:8882/apps/hive/warehouse/database.db/table/date=2018-01-01/country=PT hdfs://10.1.1.1:8999/hive/warehouse/database.db/table/date=2018-01-01/country=PT'
        self.assertEqual(expected.split(" "), actual)

    def test_distcp_cmd_overwrite_config(self):
        source_host = '10.0.0.0'
        source_port = '8882'
        source_path = 'apps/hive/warehouse'
        target_host = '10.1.1.1'
        target_port = '8999'
        target_path = 'hive/warehouse'
        database = 'database'
        table = 'table'
        config = '/home/bedrock'

        actual = create_distcp_copy_between_clusters_absolute_cmd(source_host, source_port, source_path, target_host, target_port,
                                                  target_path, database, table, config=config)
        expected = "hadoop --config /home/bedrock distcp -D ipc.client.fallback-to-simple-auth-allowed=true -overwrite webhdfs://10.0.0.0:8882/apps/hive/warehouse/database.db/table hdfs://10.1.1.1:8999/hive/warehouse/database.db/table"

        self.assertEqual(expected.split(" "), actual)

    def test_beeline_runner_cmd(self):
        host = '10.0.0.0'
        port = '8882'
        database = 'database'
        filepath = '/home/tr/script.hql'
        hive_path = '"jdbc:hive2://10.0.0.0:8882/database"'

        actual = create_beeline_runner_cmd(host=host, port=port, database=database, file_path=filepath)
        expected = 'beeline -n "" -p "" -u ' + hive_path + ' -f /home/tr/script.hql'

        self.assertEqual(expected.split(" "), actual)

    def test_beeline_runner_cmd_usr_and_pwd(self):
        host = '10.0.0.0'
        usr = 'bedrock'
        pwd = 'br'
        port = '8882'
        database = 'database'
        filepath = '/home/script.hql'
        hive_path = '"jdbc:hive2://10.0.0.0:8882/database"'

        actual = create_beeline_runner_cmd(host=host, port=port, database=database, usr=usr, pwd=pwd,
                                                          file_path=filepath)
        expected = 'beeline -n bedrock -p br -u ' + hive_path + ' -f /home/script.hql'
        self.assertEqual(expected.split(" "), actual)

    def test_beeline_runner_cmd_default_port(self):
        host = '10.0.0.0'
        database = 'database'
        filepath = 'script.hql'
        hive_path = '"jdbc:hive2://10.0.0.0:10000/database"'

        actual = create_beeline_runner_cmd(host=host, database=database, file_path=filepath)
        expected = 'beeline -n "" -p "" -u ' + hive_path + ' -f script.hql'

        self.assertEqual(expected.split(" "), actual)

    def test_beeline_runner_cmd_with_kerberos_principal(self):
        host = '10.0.0.0'
        port = '8882'
        database = 'database'
        principal = "hive/tr.co.uk@BOE.CO.UK"
        filepath = 'script.hql'
        hive_path = '"jdbc:hive2://10.0.0.0:8882/database;principal=hive/tr.co.uk@BOE.CO.UK;auth=kerberos"'

        actual = create_beeline_runner_cmd(host=host, port=port, database=database, principal=principal,
                                                          file_path=filepath)
        expected = 'beeline -n "" -p "" -u ' + hive_path + ' -f script.hql'

        self.assertEqual(expected.split(" "), actual)

    def test_hive_properties(self):
        actual = get_hive_properties()
        expected = [
            'set hive.msck.path.validation=ignore;'
        ]
        self.assertEqual(expected, actual)

    def test_recover_partitions_cmd(self):
        database = 'database'
        table = 'table'

        properties = [
            'set hive.msck.path.validation=ignore;'
        ]
        expected = properties + ['MSCK REPAIR TABLE %s.%s;' % (database, table)]

        actual = create_recover_partitions_msck_cmd(database=database, table=table)
        self.assertEqual(expected, actual)

    def test_kerberos_init(self):
        keytab_path = '/etc/security/keytabs/bedrock_tr.keytab'
        principal = 'bedrock@DATAHUB01.BOE.BANKOFENGLAND.CO.UK'

        actual = create_kerberos_init_cmd(keytab_path, principal)
        expected = 'kinit -kt /etc/security/keytabs/bedrock_tr.keytab bedrock@DATAHUB01.BOE.BANKOFENGLAND.CO.UK'

        self.assertEqual(expected.split(" "), actual)

    def test_kerberos_destroy(self):
        actual = create_kerberos_destroy_cmd()
        expected = ['kdestroy']
        self.assertEqual(expected, actual)

    def test_yarn_app_list_cmd(self):
        states = ['RUNNING']
        actual = create_yarn_app_list_cmd(states=states)
        expected = 'yarn application -list -appStates RUNNING'
        self.assertEqual(expected.split(" "), actual)
