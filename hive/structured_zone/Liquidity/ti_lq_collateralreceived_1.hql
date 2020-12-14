USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_collateralreceived_1
(
account_id						string
,collateral_type				string
,collateral_type_other			string
,collateral_isin				string
,collateral_country_iso_code	string
,collateral_maturity_date		date
,collateral_custodian_lei		string
,collateral_iso_currency		string
,collateral_market_value		decimal(38,2)
,collateral_cover_value			decimal(38,2)
,collateral_permitted_usage		string
,collateral_first_usable_date	date
,scenario_id					int
,collateral_stressed_scenario_value	decimal(38,2)
,file_name									  string    comment "XML file name created in HUB"
,load_time									  timestamp comment "Execution time in HUB"
,unique_id									  string    comment "Unique ID generated for each row in HUB"
,reporting_period_start						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD" 
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');