USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1
(
 defaultfund                                      string
,clearingservice                              string
,clearingmember_lei                              string
,edm_clearingmember_full_name                  string           comment 'EDM Party table Full Name'
,edm_clearingmember_ultimateparent_full_name   string           comment 'EDM Party table Full Name'
,account_type                                  string           
,otheraccount_type                              string           
,account_id                                      string           
,initialmargin_iso_currency                      string           
,initialmargin_iso_currency_exists_edm          boolean          comment 'Check in EDM Currency table True if currecny exists False if not'
,scenario_id                                  int
,profit_and_loss_scenario_amount              decimal(38,2)
,edm_fx_mid_rate_exists                       boolean          comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                              decimal(38,12)   comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,profit_and_loss_scenario_amount_gbp          decimal(38,2)    comment 'if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate'
,profit_and_loss_date                          date
,unique_id                                      string           comment 'Unique ID generated for each row in HUB'
,reporting_period_start                          date                comment 'this is from reportingheader table - format YYYY-MM-DD'
,reporting_period_end                          date                comment 'this is from reportingheader table - format YYYY-MM-DD'
,edm_ccp_name                                 string           comment 'from header table'
)
partitioned  by
(
ccp_lei                            string comment "this is from reportingheader table"
,reference                        string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,defaultfund');