USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE ti_lq_ccpmemberentities_1(
   entity_full_name                             string,
   entity_lei                                   string,
   ultimateparent_full_name                     string,
   ultimateparent_lei                           string,
   clearingmember_flag                          boolean,
   investment_agent_flag                        boolean,
   investment_counterparty_flag                 boolean,
   paymentbank_flag                             boolean,
   custodian_flag                               boolean,
   committed_secured_liquidityprovider_flag     boolean,
   uncommitted_secured_liquidityprovider_flag   boolean,
   committed_unsecured_liquidityprovider_flag   boolean,
   uncommitted_unsecured_liquidityprovider_flag boolean,
   committed_fxprovider_flag                    boolean,
   uncommitted_fxprovider_flag                  boolean,
   unique_id                                    string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start                       date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end                         date COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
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
