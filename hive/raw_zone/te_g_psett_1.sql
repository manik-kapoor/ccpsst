USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_g_psett_1(
    `date` string,
    `default_fund` string,
    `clearing_service` string,
    `clearing_member_lei` string,
    `account_type` string,
    `account_id` string,
    `isin_ticker` string,
    `isin_ticker_main_currency` string,
    `cash_leg_currency` string,
    `direction_of_settlement_requirement` string,
    `cash_amount` string,
    `market_value_of_non_cash_leg` string,
    `value_of_non_cash_leg_under_scenario_1` string,
    `value_of_non_cash_leg_under_scenario_2` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/g_psett/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');
