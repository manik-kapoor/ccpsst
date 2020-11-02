USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1
(
liquidity_facilities_id				 string
,liquidity_provider_na_flag			 string
,liquidity_provider_lei				 string
,commitment_type					 string
,security_type						 string
,liquidity_term						 string
,first_usable_date					 date
,iso_currency_obtained				 string
,cash_iso_currency_provided			 string
,collateral_provided_iso_countrycode string
,exclusive							 boolean
,liquidity_amount_gbp				 decimal(38,2)
,file_name						     string    comment "XML file name created in HUB"
,load_time						     timestamp comment "Execution time in HUB"
,unique_id						     string    comment "Unique ID generated for each row in HUB"
,reporting_period_start						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end			     date 	   comment "this is from reportingheader table - format YYYY-MM-DD" 
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique identification of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
