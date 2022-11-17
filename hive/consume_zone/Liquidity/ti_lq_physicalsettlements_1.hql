USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_physicalsettlements_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,settlement_date                                   date
,account_id                                           string
,isin                                               string
,non_isin_identifier                               string
,instrument_main_iso_currency                       string
,instrument_main_iso_currency_exists_edm                   boolean        comment "Check on EDM Currency True if Currecnt exists False if not"
,cashleg_iso_currency                               string
,cashleg_iso_currency_exists_edm                   boolean
,direction_of_settlement_requirement               string
,cash_amount                                       decimal(38,2)
,edm_fx_mid_rate_cashleg_exists                       boolean          comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_cashleg                           decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,cash_amount_gbp                                   decimal(38,2)  comment 'if currecny exists in EDM fxrate then cash_amount * edm_fx_mid_rate_cashleg else NULL'
,market_value_of_noncashleg                           decimal(38,2)
,edm_fx_mid_rate_instrument_main_exists               boolean          comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_instrument_main                   decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,market_value_of_noncashleg_gbp                    decimal(38,2)  comment 'if currecny exists in EDM fxrate then market_value_of_noncashleg * edm_fx_mid_rate_isin_main else NULL'
,scenario_id                                       int
,value_of_noncashleg_under_scenario                   decimal(38,2)
,value_of_noncashleg_under_scenario_gbp            decimal(38,2)  comment 'if currecny exists in EDM fxrate then value_of_noncashleg_under_scenario * edm_fx_mid_rate_isin_main else NULL'  
,unique_id                                           string       comment "Unique ID generated for each row in HUB"
,reporting_period_start                               date         comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                               date         comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                      string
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
    'orc.bloom.filter.columns'='edm_ccp_name,edm_clearingmember_ultimateparent_full_name');
