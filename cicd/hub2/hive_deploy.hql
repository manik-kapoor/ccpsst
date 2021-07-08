use ${hiveconf:refined_db};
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

