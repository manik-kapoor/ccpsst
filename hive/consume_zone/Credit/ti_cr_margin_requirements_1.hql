USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                                        string           COMMENT "Type of non-VM margin"
,additional_margin_or_other_type                    string           COMMENT "Additional information on margin type"
,requirement_iso_currency                           string           COMMENT "Currency in which the margin is payable"
,requirement_iso_currency_exists_edm                boolean          COMMENT "Boolean value for Currency exists i n EDM"
,requirement_amount                                 decimal(38,2)    COMMENT "Required margin"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,requirement_amount_gbp                             decimal(38,2)    COMMENT "Midrate * requirement_amount  NULL if midrate is NULL"
,cross_default_fund_offset                          boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
,unique_id                                          string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date             COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader"
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY",
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,,edm_clearingmember_ultimateparent_full_name,margin_type');