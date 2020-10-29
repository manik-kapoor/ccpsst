USE ${hiveconf:ccpsst_rz_db};

CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1
(
liquidity_facilities_id				             string
,liquidity_provider_na_flag			             string
,liquidity_provider_lei				             string
,liquidity_provider_full_name                    string
,liquidity_provider_ultimate_parent_full_name    string
,commitment_type					             string
,security_type						             string
,liquidity_term						             string
,first_usable_date					             date
,iso_currency_obtained				             string
,iso_currency_obtained_exists_edm		         boolean
,cash_iso_currency_provided			             string
,cash_iso_currency_provided_exists_edm	         string
,collateral_provided_iso_countrycode             string
,collateral_provided_iso_countrycode_exits_edm  string
,exclusive							             boolean
,liquidity_amount_gbp					         decimal(38,2)
,file_name						                 string    comment "XML file name created in HUB"
,load_time						                 timestamp comment "Execution time in HUB"
,unique_id						                 string    comment "Unique ID generated for each row in HUB"
,reporting_period_start				  	          	  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end			                 date 	   comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                    string
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY'
	'orc.bloom.filter.columns'='edm_ccp_name,file_name,liquidity_term');
