USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_ingestion_log_1(
        `analysts` string,
        `dataset_name` string,
        `target_database` string,
        `target_table` string,
        `writeback_verifier` string,
        `time` string,
        `ingestion_status` string,
        `ingestion_error_msg` string,
        `datafile_name` string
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