USE ${hiveconf:dq_db};

CREATE TABLE IF NOT EXISTS ti_dq_detailed_results_1(
    `execution_id` string,
    `dimension` string,
    `rule_severity` string,
    `rule_id` string,
    `rule_name` string,
    `rule_failure_reason` string,
    `target_table` string,
    `target_column` string,
    `value` string,
    `unique_id` string
)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
    'orc.compress'='SNAPPY');