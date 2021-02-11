USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_1(
defaultfund                                   string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice                              string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                           string          COMMENT "The LEI of the clearing member"
,edm_clearingmember_full_name                 string          COMMENT "Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name  string          COMMENT "Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                 string          COMMENT "The type of clearing account"
,otheraccount_type                            string          COMMENT "Additional information on account type"
,account_id                                   string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,initialmargin_iso_currency                   string          COMMENT "The initial margin currency of the account"
,initialmargin_iso_currency_exists_edm        boolean         COMMENT "Boolean value for ISO Currency exists in EDM"
,scenario_id                                  int             COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,profit_and_loss_scenario_amount              decimal(38,12)  COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,edm_fx_mid_rate_exists                       boolean         COMMENT "check in EDM fx_rates if currecy exists - True if exixts else False"
,edm_fx_mid_rate                              decimal(38,12)  COMMENT "If currcny exists in EDM fxrate get the mid_rate else NULL"
,profit_and_loss_scenario_amount_gbp          decimal(38,2)   COMMENT "if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate"
,profit_and_loss_date                         date            COMMENT "The date on which the P/L is realised"
,unique_id                                    string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                 string
)
PARTITIONED BY (
ccp_lei                                       string          COMMENT "From reportingheader"
,reference                                    string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                      int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name');