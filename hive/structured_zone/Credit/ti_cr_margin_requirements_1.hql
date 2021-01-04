USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_1 (
account_id                                string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                               string           COMMENT "Type of non-VM margin"
,additional_margin_or_other_type           string           COMMENT "Additional information on margin type"
,requirement_iso_currency                  string           COMMENT "Currency in which the margin is payable"
,requirement_amount                        decimal(38,2)    COMMENT "Required margin"
,cross_default_fund_offset                 boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
,unique_id                                 string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                    date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                      date             COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader"
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");