USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei                              string
,edm_clearingmember_full_name                  string
,edm_clearingmember_ultimateparent_full_name   string
,iso_currency                                  string
,iso_currency_exists_edm                       boolean
,defaultfund                                  string
,defaultfund_contribution_value                  decimal(38,2)
,edm_fx_mid_rate_exists                          boolean        comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                              decimal(38,12)
,defaultfund_contribution_value_gbp              decimal(38,2)
,unique_id                                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                        date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                          date       comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                 string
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