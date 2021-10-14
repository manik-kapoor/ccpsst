USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE ti_lq_cashpaymentsreceipts_1(
   payment_receipt_date           date,
   account_id                     string,
   flow_type                      string,
   direction                      string,
   iso_currency                   string,
   associated_paymentbank_na_flag string,
   associated_paymentbank_lei     string,
   backup_paymentbank_na_flag     string,
   backup_paymentbank_lei         string,
   scenario_id                    int,
   payment_receipt_amount         decimal(38,2),
   unique_id                      string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start         date   COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end           date   COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
 PARTITIONED BY (
   ccp_lei   string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version   int    COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');
