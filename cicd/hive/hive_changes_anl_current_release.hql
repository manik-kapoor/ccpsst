INSERT INTO boe_dev_replication_management.source_table
SELECT a.* FROM
(SELECT
'boe_{env_name}_ccpsst_consume.ti_cr_account_position_agricultural_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_agricultural_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_agricultural_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;