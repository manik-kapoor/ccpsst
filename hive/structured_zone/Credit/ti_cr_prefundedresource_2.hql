USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_prefundedresource_2(
default_waterfall_code                        string
,default_waterfall_layer                      string
,available_at_level                           string
,scenario_id                                  string
,iso_currency                                 string
,amount                                       double
,description                                  string
,reference_date                               date
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');