CREATE TABLE ti_lq_clearingmembersaccounts_1(
   defaultfund                            string,
   clearingservice                        string,
   clearingmember_lei                     string,
   account_type                           string,
   otheraccount_type                      string,
   account_id                             string,
   initialmargin_iso_currency             string,
   scenario_id                            int,
   profit_and_loss_scenario_amount        decimal(38,2),
   profit_and_loss_date                   date,
   unique_id                              string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start                 date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end                   date COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
 PARTITIONED BY (
   ccp_lei                  string COMMENT 'this is from reportingheader table',
   reference                string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version                  int    COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');