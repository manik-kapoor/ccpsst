INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_agricultural_1' as table_name,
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


INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_bonds_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_bonds_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_bonds_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_credit_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_credit_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_credit_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_emissions_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_emissions_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_emissions_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_coal_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_coal_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_coal_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_oil_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_oil_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_oil_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_other_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_other_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_energy_other_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_equities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_equities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_equities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_equity_derivative_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_equity_derivative_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_equity_derivative_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_fixed_income_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_fixed_income_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_fixed_income_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_freight_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_freight_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_freight_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_fx_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_fx_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_fx_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_metals_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_metals_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_account_position_metals_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_ccpmemberentities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_ccpmemberentities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_ccpmemberentities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_clearingmembersaccounts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_clearingmembersaccounts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_clearingmembersaccounts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_collateralreceived_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_collateralreceived_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_collateralreceived_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_defaultfundcontribution_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_defaultfundcontribution_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_defaultfundcontribution_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_agricultural_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_agricultural_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_agricultural_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_bonds_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_bonds_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_bonds_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_credit_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_credit_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_credit_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_emissions_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_emissions_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_emissions_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_coal_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_coal_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_coal_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_oil_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_oil_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_oil_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_other_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_other_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_energy_other_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_equities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_equities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equity_derivative_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_equity_derivative_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_equity_derivative_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fixed_income_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_fixed_income_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_fixed_income_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_freight_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_freight_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_freight_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fx_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_fx_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_fx_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_metals_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_metals_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_liquidation_costs_metals_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_margin_requirements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_margin_requirements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_margin_requirements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_power_of_assessment_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_power_of_assessment_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_power_of_assessment_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_reportingheader_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_reportingheader_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_reportingheader_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_skininthegame_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_cr_skininthegame_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_cr_skininthegame_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_cashpaymentsreceipts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_cashpaymentsreceipts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_cashpaymentsreceipts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_ccpmemberentities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_ccpmemberentities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_ccpmemberentities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_clearingmembersaccounts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_clearingmembersaccounts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_clearingmembersaccounts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_collateralreceived_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_collateralreceived_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_collateralreceived_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_defaultfundcontribution_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_defaultfundcontribution_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_defaultfundcontribution_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_liquidityfacilities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_liquidityfacilities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_liquidityfacilities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_operationalrequirements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_operationalrequirements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_operationalrequirements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_otherinvestments_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_otherinvestments_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_otherinvestments_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_physicalsettlements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_physicalsettlements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_physicalsettlements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_reportingheader_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_reportingheader_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_reportingheader_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_reverserepoinvestments_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name','${hivevar:consume_db_anl}.ti_lq_reverserepoinvestments_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name','${hivevar:consume_db_anl}.ti_lq_reverserepoinvestments_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;