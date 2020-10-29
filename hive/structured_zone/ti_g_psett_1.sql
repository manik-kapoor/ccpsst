USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_g_psett_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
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