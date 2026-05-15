USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_2 (
default_waterfall_code                    string
,clearing_member_code                      string
,account_id                                string
,margin_type                               string
,margin_type_detail                        string
,requirement_iso_currency                  string
,requirement_amount                        double
,reference_date                            date
,unique_id                                 string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                    date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                      date             COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                    string COMMENT "From reportingheader"
,reference                                 string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                   int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");