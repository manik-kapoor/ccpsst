USE ${hiveconf:dq_db};

CREATE TABLE IF NOT EXISTS ti_dq_per_rule_results_1(
    `execution_id` string,
    `rule_id` string,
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