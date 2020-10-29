USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_a_ent_1(
    `entity_full_name` string,
    `entity_lei` string,
    `ultimate_parent_full_name` string,
    `ultimate_parent_lei` string,
    `clearing_member` string,
    `investment_agent` string,
    `investment_counterparty` string,
    `payment_bank` string,
    `custodian` string,
    `secured_liquidity_provider_committed` string,
    `secured_liquidity_provider_uncommitted` string,
    `unsecured_liquidity_provider_committed` string,
    `unsecured_liquidity_provider_uncommitted` string,
    `fx_provider_committed` string,
    `fx_provider_uncommitted` string
)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'quoteChar'='\"',
    'separatorChar'=',')
STORED AS INPUTFORMAT
    'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/a_ent/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');