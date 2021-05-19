USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_c_collrec_1(
    `default_fund` string,
    `clearing_service` string,
    `clearing_member_lei` string,
    `account_type` string,
    `account_id` string,
    `collateral_type` string,
    `collateral_isin_ticker` string,
    `collateral_country_code` string,
    `collateral_maturity` string,
    `collateral_custodian` string,
    `collateral_currency` string,
    `collateral_market_value` string,
    `collateral_cover_value` string,
    `collateral_stressed_value_scenario_1` string,
    `collateral_permitted_usage` string,
    `collateral_permitted_usage_id` string,
    `collateral_first_usable` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/c_collrec/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');