USE ${hiveconf:dq_db};

CREATE TABLE IF NOT EXISTS ti_rules_1(
    `ruleset_name` string,
    `ruleset_datetime` string,
    `rule_id` string,
    `dimension` string,
    `rule_severity` string,
    `rule_name` string,
    `rule_type` string,
    `source_table` string,
    `source_column` string,
    `target_table` string,
    `target_column` string,
    `tertiary_table` string,
    `tertiary_column` string,
    `values` string,
    `rule_type_value` int,
    `self_column_join` string,
    `start_value_date` string,
    `end_value_date` string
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