USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_collateralreceived_2(
default_waterfall_code                 string
,clearing_member_code                   string
,account_id                             string
,collateral_isin                        string
,collateral_iso_currency                string
,aggregation_iso_currency               string
,collateral_iso_country_code            string
,collateral_type                        string
,collateral_type_other                  string
,collateral_maturity_date               date
,issuer_lei                             string
,risk_factor_id                         string
,modified_duration                      double
,collateral_custodian_lei               string
,collateral_first_usable_date           date
,default_waterfall_layer                string
,collateral_permitted_usage             string
,collateral_pool_code                   string
,scenario_id                            string
,collateral_stressed_scenario_value     double
,reference_date                         date
,unique_id                              string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                 date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                               string          COMMENT "From reportingheader "
,reference                             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');