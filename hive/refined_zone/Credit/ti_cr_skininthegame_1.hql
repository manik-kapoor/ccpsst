USE ${hiveconf:ccpsst_rz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_skininthegame_1 (
 defaultfund                string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice            string          COMMENT "The CCP's unique internal identifier for the clearing service Where the default fund covers a single clearing service report the same internal identifier for the default funds"
,iso_currency               string          COMMENT "The 3-digit ISO currency code"
,iso_currency_exists_edm    boolean         COMMENT "Check in EDM ID currency existins in table Currency"
,sitg_amount                decimal(38,2)   COMMENT "Skin-in-the-game provided by CCP for a given service"
,edm_fx_mid_rate_exists     boolean         COMMENT "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate            decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,sitg_amount_gbp            decimal(38,2)    COMMENT "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader"
,reporting_period_end       date           COMMENT "From reportingheader"
,edm_ccp_name               string )
PARTITIONED BY (
ccp_lei                     string          COMMENT "From reportingheader"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");