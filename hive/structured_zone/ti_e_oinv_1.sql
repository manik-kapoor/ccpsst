USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_e_oinv_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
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
PARTITIONED BY (
    `ccp_name` string)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
    'orc.compress'='SNAPPY');