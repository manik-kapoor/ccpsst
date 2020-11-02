USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_f_cpayrec_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
    `date` string,
    `scenario` string,
    `default_fund` string,
    `clearing_service` string,
    `clearing_member_lei` string,
    `account_type` string,
    `account_id` string,
    `flow_type` string,
    `direction` string,
    `currency` string,
    `amount` string,
    `associated_payment_bank` string,
    `payment_bank_lei` string,
    `backup_payment_bank_lei` string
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