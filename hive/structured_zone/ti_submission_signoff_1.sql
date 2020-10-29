USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_submission_signoff_1(
    `ccp_name` string,
    `submission_name` string,
    `submission_date` timestamp,
    `ruleset_name` string,
    `validation_execution_id` string,
    `validation_timestamp` timestamp,
    `validation_result` string,
    `validation_errors` int,
    `validation_warnings` int,
    `signoff_comments` string,
    `signoff_filesite_link` string,
    `signoff_status` string,
    `signoff_timestamp` timestamp
)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
    'orc.compress'='SNAPPY'
);