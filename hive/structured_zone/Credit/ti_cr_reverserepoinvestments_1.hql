USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_reverserepoinvestments_1(
unique_instrument_id                        int            COMMENT "The CCP should provide a unique instrument to label instruments within a repo tradeID"
,reverserepo_trade_id                       string         COMMENT "The CCP should provide a unique ID for each reverse repo trade"
,reverserepo_type                           string         COMMENT "The type of reverse repo - BRR,TRR"
,reverserepo_collateral_type                string         COMMENT "The type of collateralisation in the reverse repo contract"
,reverserepo_counterparty_lei               string
,reverserepo_investmentagent_na_flag        string
,reverserepo_investmentagent_lei            string
,settlement_status_flag                     boolean
,settlement_dateleg_1                       date
,settlement_dateleg_2                       date
,cash_iso_currency                          string
,cash_amountleg_1                           decimal(38,2)
,cash_amountleg_2                           decimal(38,2)
,collateral_isin                            string
,collateral_maturity_date                   date
,collateral_iso_country_code                string
,collateral_iso_currency                    string
,collateral_market_value                    decimal(38,2)
,collateral_custodian_lei                   string
,scenario_id                                int
,collateral_stressed_scenario_value         decimal(38,2)
,unique_id                                  string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                     date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                       date           COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader "
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");