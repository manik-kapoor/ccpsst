USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_d_rrinv_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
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