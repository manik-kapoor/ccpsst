USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
  ccp_name string COMMENT 'Name of CCP',
   edm_ccp_name string COMMENT 'LEI FUll Name from EDM - MOSR DB Party table in HUB',
   reporting_period_start date COMMENT 'Stress test period Start date',
   reporting_period_end date COMMENT 'Stress test period End date',
   data_file_name string COMMENT 'XML file name created in HUB',
   load_timestamp timestamp COMMENT 'Execution time in HUB',
   unique_id string COMMENT 'Unique ID generated for each row in HUB')
 PARTITIONED BY (
   ccp_lei string COMMENT 'LEI ID for CCP',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
STORED AS ORC
TBLPROPERTIES (
'orc.compress'='SNAPPY');