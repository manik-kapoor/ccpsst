USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_operational_requirements_1(
    `unique_id` string,
    `file_name` string,
    `file_submission_date` string,
    `file_ingestion_date` timestamp,
    `ccp` string,
    `impact` string,
    `value` string,
    `currency` string,
    `date` date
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