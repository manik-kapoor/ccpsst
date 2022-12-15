use ${hiveconf:structured_db};
alter table ti_lq_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_collateralreceived_1 change uniqueid unique_id string;
drop table if exists ti_lq_operationalrequirements_1;
CREATE TABLE ti_lq_operationalrequirements_1(
   payment_name string,
   requirement_category string,
   payment_date date,
   iso_currency string,
   currency_amount decimal(38,2),
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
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
   'orc.compress'='SNAPPY');
drop table if exists ti_lq_liquidityfacilities_1;
CREATE TABLE ti_lq_liquidityfacilities_1(        
   liquidity_facilities_id string,                
   liquidity_provider_na_flag string,             
   liquidity_provider_lei string,                 
   commitment_type string,                        
   security_type string,                          
   liquidity_term string,                         
   first_usable_date date,                        
   iso_currency_obtained string,                  
   cash_iso_currency_provided string,             
   collateral_provided_iso_countrycodes string,   
   exclusive boolean,                             
   liquidity_amount_gbp decimal(38,2),            
   unique_id string COMMENT 'Unique ID generated for each row in HUB',  
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',  
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD') 
 PARTITIONED BY (                                   
   ccp_lei string COMMENT 'this is from reportingheader table',  
   reference string COMMENT 'From BEEDS manifest file - for unique identification of submission',  
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1') 
 ROW FORMAT SERDE                                   
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'      
 STORED AS INPUTFORMAT                              
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'  
 OUTPUTFORMAT                                       
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat' 
TBLPROPERTIES (                    
   'orc.compress'='SNAPPY');
use ${hiveconf:refined_db};
alter table ti_lq_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_collateralreceived_1 change uniqueid unique_id string;
drop table if exists ti_lq_operationalrequirements_1;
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
   'orc.compress'='SNAPPY');
drop table if exists ti_lq_liquidityfacilities_1;
CREATE TABLE ti_lq_liquidityfacilities_1(
   liquidity_facilities_id string,
   liquidity_provider_na_flag string,
   liquidity_provider_lei string,
   liquidity_provider_full_name string,
   liquidity_provider_ultimate_parent_full_name string,
   commitment_type string,
   security_type string,
   liquidity_term string,
   first_usable_date date,
   iso_currency_obtained string,
   iso_currency_obtained_exists_edm boolean,
   cash_iso_currency_provided string,
   cash_iso_currency_provided_exists_edm boolean,
   collateral_provided_iso_countrycodes string,
   collateral_provided_iso_countrycode_exists_edm boolean,
   exclusive boolean,
   liquidity_amount_gbp decimal(38,2),
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');
 use ${hiveconf:consume_db};
alter table ti_lq_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_clearingmembersaccounts_1 change profit_and_loss_scenario_amount profit_and_loss_scenario_amount decimal(38,2);
alter table ti_cr_collateralreceived_1 change uniqueid unique_id string;
 drop table if exists ti_lq_operationalrequirements_1;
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
drop table if exists ti_lq_liquidityfacilities_1;
CREATE TABLE ti_lq_liquidityfacilities_1(
   liquidity_facilities_id string,
   liquidity_provider_na_flag string,
   liquidity_provider_lei string,
   liquidity_provider_full_name string,
   liquidity_provider_ultimate_parent_full_name string,
   commitment_type string,
   security_type string,
   liquidity_term string,
   first_usable_date date,
   iso_currency_obtained string,
   iso_currency_obtained_exists_edm boolean,
   cash_iso_currency_provided string,
   cash_iso_currency_provided_exists_edm boolean,
   collateral_provided_iso_countrycodes string,
   collateral_provided_iso_countrycode_exists_edm boolean,
   exclusive boolean,
   liquidity_amount_gbp decimal(38,2),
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
   'orc.compress'='SNAPPY',
   'orc.bloom.filter.columns'='edm_ccp_name,liquidity_term');

