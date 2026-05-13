USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_cr_clearingmemberfinancialresources_2(
entity_code                                   string    COMMENT "The code of the legal entity"
,iso_currency                                 string    COMMENT "The currency code"
,as_of_date                                   date
,actual_value                                 double
,required_amount                              double
,type                                         string
,source                                       string
,note                                         string
,reference_date                               date
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
hccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');