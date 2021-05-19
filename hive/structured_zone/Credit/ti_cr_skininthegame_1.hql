USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_skininthegame_1 (
defaultfund                string           COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice            string          COMMENT "The CCP's unique internal identifier for the clearing service Where the default fund covers a single clearing service report the same internal identifier for the default funds"
,iso_currency               string          COMMENT "The 3-digit ISO currency code"
,sitg_amount                decimal(38,2)   COMMENT "Skin-in-the-game provided by CCP for a given service"
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader"
,reporting_period_end       date)           COMMENT "From reportingheader"
PARTITIONED BY (
ccp_lei                     string           COMMENT "From reportingheader"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");