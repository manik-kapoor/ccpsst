USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_h_liqfac_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
    `liquidity_provider_lei` string,
    `commitment_type` string,
    `security_type` string,
    `liquidity_term` string,
    `first_usable` string,
    `currency_obtained` string,
    `cash_currency_provided` string,
    `collateral_provided_country_code` string,
    `liquidity_amount` string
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