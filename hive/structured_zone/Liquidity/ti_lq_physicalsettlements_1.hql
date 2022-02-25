USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_physicalsettlements_1
(
settlement_date                     date
,account_id                         string
,isin                               string
,non_isin_identifier                string
,instrument_main_iso_currency       string
,cashleg_iso_currency               string
,direction_of_settlement_requirement string
,cash_amount                        decimal(38,2)
,market_value_of_noncashleg         decimal(38,2)
,scenario_id                        int
,value_of_noncashleg_under_scenario decimal(38,2)
,unique_id                          string   comment "Unique ID generated for each row in HUB"
,reporting_period_start             date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end               date     comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei      string comment "this is from reportingheader table"
,reference   string comment "From BEEDS manifest file - for unique identification of submission"
,version     int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
