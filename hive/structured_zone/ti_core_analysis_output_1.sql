USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_core_analysis_output_1(
  `file_name` string,
  `submission_file_name` string,
  `currency` string,
  `porting` string,
  `investmentagent` string,
  `default1` string,
  `default2` string,
  `date` string,
  `scenario` string,
  `cash_deposits` string,
  `collateral_acc_level` string,
  `collateral_ccp_level` string,
  `collateral_cm_level` string,
  `committed_unsecured` string,
  `govt_bonds` string,
  `outright_purchases` string,
  `physical_settlements_cash_in` string,
  `physical_settlements_cash_out` string,
  `physical_settlements_securities_in` string,
  `physical_settlements_securities_out` string,
  `repo_cash_out` string,
  `repo_cash` string,
  `repo_liquidation` string,
  `settlements_1` string,
  `settlements_2` string,
  `vm_default_1` string,
  `vm_default_2` string,
  `vm_shortfall_1` string,
  `vm_shortfall_2` string,
  `repo_capacity_impact` string,
  `operational_requirements` string,
  `asset_emcumbrance` string,
  `balance` string)
PARTITIONED BY ( `ccp` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
  'orc.compress'='SNAPPY'
)