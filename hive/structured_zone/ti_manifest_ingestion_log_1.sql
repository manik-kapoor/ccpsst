USE ${hiveconf:sz_db};

CREATE TABLE IF NOT EXISTS ti_manifest_ingestion_log_1(
      `entity_id` string,
      `entity_name` string,
      `submission_pack_id` string,
      `name` string,
      `reference` string,
      `submission_date_time` timestamp,
      `submission_pack_version` string,
      `original_file_uploaded` string,
      `manifest_file_name` string,
      `xml_file_name` string,
      `entity_reference` string,
      `dataset_name` string)
PARTITIONED BY (
  `project_name` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
    'orc.compress'='SNAPPY'
);