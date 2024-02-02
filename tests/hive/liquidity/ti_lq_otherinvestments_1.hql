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
,unique_id                          string
,reporting_period_start             date
,reporting_period_end               date
)
partitioned  by
(
ccp_lei     string
,reference  string
,version    int
)
stored as orc;