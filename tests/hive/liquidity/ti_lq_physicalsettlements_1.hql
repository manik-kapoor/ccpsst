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
,unique_id                          string
,reporting_period_start             date
,reporting_period_end               date
)
partitioned  by
(
ccp_lei      string
,reference   string
,version     int
)
stored as orc;
