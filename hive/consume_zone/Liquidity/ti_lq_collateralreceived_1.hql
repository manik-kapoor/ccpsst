USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_collateralreceived_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,account_id                                           string
,collateral_type                                   string
,collateral_type_other                               string
,collateral_isin                                   string
,collateral_country_iso_code                       string
,collateral_country_iso_code_exists_edm            boolean        comment "Check in EDM Country table True if countrycode exists False if not"
,collateral_maturity_date                           date
,collateral_custodian_lei                           string
,edm_collateral_custodian_full_name                 string         comment "from EDM Party Fullname get the data from Table A"
,edm_collateral_custodian_ultimateparent_full_name  string          comment "from EDM Party Fullname get the data from Table A"
,collateral_iso_currency                           string
,collateral_iso_currency_exists_edm                boolean         comment "Check on EDM Currency True if Currecnt exists False if not"
,collateral_market_value                           decimal(38,2)  
,collateral_cover_value                               decimal(38,2)
,edm_fx_mid_rate_exists                            boolean         comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                                   decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,collateral_market_value_gbp                       decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_market_value * edm_fx_mid_rate else NULL'
,collateral_cover_value_gbp                        decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_cover_value * edm_fx_mid_rate else NULL'
,collateral_permitted_usage                           string
,collateral_first_usable_date                       date
,scenario_id                                       int
,collateral_stressed_scenario_value                   decimal(38,2)
,collateral_stressed_scenario_value_gbp            decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_stressed_scenario_value * edm_fx_mid_rate else NULL'
,unique_id                                           string          comment "Unique ID generated for each row in HUB"
,reporting_period_start                               date            comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                               date            comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                      string          comment 'from header table'
)
partitioned  by
(
ccp_lei                            string comment "this is from reportingheader table"
,reference                        string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,collateral_type');