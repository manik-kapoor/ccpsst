USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_lq_reverserepoinvestments_1
(
unique_instrument_id                    int
,reverserepo_trade_id                   string
,reverserepo_type                       string
,reverserepo_collateral_type            string
,reverserepo_counterparty_lei           string
,reverserepo_investmentagent_na_flag    string
,reverserepo_investmentagent_lei        string
,settlement_status_flag                 boolean
,settlement_dateleg_1                   date
,settlement_dateleg_2                   date
,cash_iso_currency                      string
,cash_amountleg_1                       decimal(38,2)
,cash_amountleg_2                       decimal(38,2)
,collateral_isin                        string
,collateral_maturity_date               date
,collateral_iso_country_code            string
,collateral_iso_currency                string
,collateral_market_value                decimal(38,2)
,collateral_custodian_lei               string
,scenario_id                            int
,collateral_stressed_scenario_value     decimal(38,2)
,unique_id                              string   comment "Unique ID generated for each row in HUB"
,reporting_period_start                 date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                   date     comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei      string comment "this is from reportingheader table"
,reference   string comment "From BEEDS manifest file - for unique idenfication of submission"
,version     int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
