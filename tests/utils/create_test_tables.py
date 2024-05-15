import os


def create_test_table(hws, database, table, test_table_ddl_path, test_table_sql_file_name=None):
    hws.dropTable(table=(database + '.' + table), ifExists=True, purge=True)

    if test_table_sql_file_name:
        sql_path_main = os.path.join(test_table_ddl_path, test_table_sql_file_name)
    else:
        sql_path_main = os.path.join(test_table_ddl_path, '%s.hql' % table)

    with open(sql_path_main, 'r') as create_table_file:
        sql = create_table_file.read().replace('\n', ' ')
        sql = sql.replace(';', '')
        hws.executeUpdate(sql)
