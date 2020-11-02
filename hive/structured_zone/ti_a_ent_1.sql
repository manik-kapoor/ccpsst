USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_a_ent_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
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