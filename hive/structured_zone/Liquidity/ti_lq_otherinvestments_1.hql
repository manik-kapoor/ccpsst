USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_otherinvestments_1
(
position_id                         int
,investment_type                    string
,investment_agent_lei               string
,investment_counterparty_lei        string
,investment_custodian_lei           string
,investment_isin                    string
,investment_maturity_date           date
,investment_iso_countrycode         string
,investment_cashvalue_iso_currency  string
,unstressed_value                   decimal(38,2)
,scenario_id                        int
,investment_stressed_scenario_value decimal(38,2)
,unique_id                          string   comment "Unique ID generated for each row in HUB"
,reporting_period_start             date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end               date     comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei     string comment "this is from reportingheader table"
,reference  string comment "From BEEDS manifest file - for unique idenfication of submission"
,version    int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');