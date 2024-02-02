CREATE TABLE IF NOT EXISTS ti_lq_collateralreceived_1
(
account_id                      string
,collateral_type                string
,collateral_type_other          string
,collateral_isin                string
,collateral_country_iso_code    string
,collateral_maturity_date       date
,collateral_custodian_lei       string
,collateral_iso_currency        string
,collateral_market_value        decimal(38,2)
,collateral_cover_value         decimal(38,2)
,collateral_permitted_usage     string
,collateral_first_usable_date   date
,scenario_id                    int
,collateral_stressed_scenario_value decimal(38,2)
,unique_id                string
,reporting_period_start   date
,reporting_period_end     date
)
partitioned  by
(
ccp_lei       string
,reference    string
,version      int
)
stored as orc;