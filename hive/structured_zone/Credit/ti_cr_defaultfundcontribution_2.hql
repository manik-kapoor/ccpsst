USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_cr_defaultfundcontribution_2
(
default_waterfall_code          string
,clearing_member_code           string
,iso_currency                   string
,scenario_id                    string
,defaultfund_contribution_value double
,reference_date                 date
,unique_id                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start         date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end           date      comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');