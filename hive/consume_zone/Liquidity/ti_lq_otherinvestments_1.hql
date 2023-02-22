USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_otherinvestments_1
(
 position_id                                            int
,investment_type                                        string
,investment_agent_lei                                    string
,edm_investment_agent_full_name                          string
,edm_investment_agent_ultimate_parent_full_name         string
,investment_counterparty_lei                            string
,investment_custodian_lei                                string
,edm_investment_counterparty_full_name                  string
,edm_investment_counterparty_ultimate_parent_full_name  string
,edm_investment_custodian_full_name                     string
,edm_investment_custodian_ultimate_parent_full_name     string
,investment_isin                                        string
,investment_maturity_date                                date
,investment_iso_countrycode                                string
,edm_investment_iso_countrycode_exists_edm              boolean         comment 'True if CountryCode exixts in EDM Country Else False'
,investment_cashvalue_iso_currency                        string
,investment_cashvalue_iso_currency_exists_edm           boolean         comment 'True if iso exixts in EDM Currency Else False'
,unstressed_value                                        decimal(38,2)
,edm_fx_mid_rate_exists                                    boolean            comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                                        decimal(38,12)  comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,unstressed_value_gbp                                   decimal(38,2)   comment 'if currecny exists in EDM fxrate then unstressed_value * edm_fx_mid_rate'
,scenario_id                                            int
,investment_stressed_scenario_value                        decimal(38,2)
,investment_stressed_scenario_value_gbp                 decimal(38,2)   comment 'if currecny exists in EDM fxrate then investment_stressed_scenario_value * edm_fx_mid_rate'
,unique_id                                                string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                    date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                    date       comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei                    string comment "this is from reportingheader table"
,reference                string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,investment_type');