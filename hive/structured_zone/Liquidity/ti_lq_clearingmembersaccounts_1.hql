USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1
(
defaultfund						    string
,clearingservice					string
,clearingmember_lei					string
,account_type						string
,otheraccount_type					string
,account_id							string
,initialmargin_iso_currency			string
,scenario_id						int
,profit_and_loss_scenario_amount	decimal(38,12)
,profit_and_loss_date				date
,file_name							string    comment "XML file name created in HUB"
,load_time							timestamp comment "Execution time in HUB"
,unique_id							string    comment "Unique ID generated for each row in HUB"
,reporting_period_start						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end				date 	  comment "this is from reportingheader table - format YYYY-MM-DD" 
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