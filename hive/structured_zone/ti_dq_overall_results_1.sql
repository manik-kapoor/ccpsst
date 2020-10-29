USE ${hiveconf:dq_db};

CREATE TABLE IF NOT EXISTS ti_dq_overall_results_1(
    `execution_id` string,
    `ccp_name` string,
    `submission_name` string,
    `submission_timestamp` timestamp,
    `ruleset_name` string,
    `timestamp` timestamp,
    `result` string
)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
    'orc.compress'='SNAPPY');