USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_e_oinv_1(
    `investment_type` string,
    `investment_agent` string,
    `investment_agent_lei` string,
    `investment_counterparty_lei` string,
    `investment_custodian_lei` string,
    `investment_isin_ticker` string,
    `investment_maturity_date` string,
    `investment_country_code` string,
    `investment_cash_value_currency` string,
    `investment_cash_value` string,
    `investment_market_value` string,
    `investment_stressed_value_scenario_1` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/e_oinv/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');