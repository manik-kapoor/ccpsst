USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_c_collrec_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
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