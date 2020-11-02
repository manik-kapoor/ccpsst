USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_d_rrinv_1(
    `reverse_repo_trade_id` string,
    `reverse_repo_type` string,
    `reverse_repo_collateral_type` string,
    `reverse_repo_counterparty` string,
    `reverse_repo_investment_agent` string,
    `reverse_repo_investment_agent_lei` string,
    `settlement_status` string,
    `settlement_date_leg_1` string,
    `settlement_date_leg_2` string,
    `cash_currency` string,
    `cash_amount_leg_1` string,
    `cash_amount_leg_2` string,
    `collateral_isin_ticker` string,
    `collateral_maturity_date` string,
    `collateral_country_code` string,
    `collateral_currency` string,
    `collateral_market_value` string,
    `collateral_stressed_value_scenario_1` string,
    `collateral_custodian` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/d_rrinv/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');