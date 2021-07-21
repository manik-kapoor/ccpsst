USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE ti_lq_operationalrequirements_1(
   payment_name string,
   requirement_category string,
   payment_date date,
   iso_currency string,
   iso_currency_exists_edm boolean,
   currency_amount decimal(38,2),
   edm_fx_mid_rate decimal(38,12),
   edm_fx_mid_rate_exists boolean COMMENT 'TRUE if edm_fx_mid_rate got a value, FALSE otherwise',
   currency_amount_gbp decimal(38,2),
   load_time timestamp COMMENT 'Execution time in HUB',
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
   'orc.bloom.filter.columns'='edm_ccp_name,file_name,payment_name',
   'orc.compress'='SNAPPY');