USE ${hiveconf:ccpsst_rz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_reverserepoinvestments_1(
 unique_instrument_id                                      int            COMMENT "The CCP should provide a unique instrument to label instruments within a repo tradeID"
,reverserepo_trade_id                                      string         COMMENT "The CCP should provide a unique ID for each reverse repo trade"
,reverserepo_type                                          string         COMMENT "The type of reverse repo - BRR,TRR"
,reverserepo_collateral_type                               string         COMMENT "The type of collateralisation in the reverse repo contract"
,reverserepo_counterparty_lei                              string
,edm_reverserepo_counterparty_full_name                    string         COMMENT "LEI Full Name from EDM Party"
,edm_reverserepo_counterparty_ultimate_parent_full_name    string         COMMENT "LEI Parent Full Name from EDM Party"
,reverserepo_investmentagent_na_flag                       string         
,reverserepo_investmentagent_lei                           string
,edm_reverserepo_investmentagent_full_name                 string         COMMENT "LEI Full Name from EDM Party"
,edm_reverserepo_investmentagent_ultimate_parent_full_name string         COMMENT "LEI Parent Full Name from EDM Party"
,settlement_status_flag                                    boolean 
,settlement_dateleg_1                                      date    
,settlement_dateleg_2                                      date    
,cash_iso_currency                                         string  
,cash_iso_currency_exists_edm                              boolean        COMMENT "True if curreny exixts in EDM Currency else False"
,cash_amountleg_1                                          decimal(38,2)   
,cash_amountleg_2                                          decimal(38,2)   
,edm_fx_mid_rate_leg_exists					               boolean        COMMENT "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_leg				                       decimal(38,12) COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,cash_amountleg_1_gbp                                      decimal(38,2)  COMMENT "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,cash_amountleg_2_gbp                                      decimal(38,2)  COMMENT "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,collateral_isin                                           string          
,collateral_maturity_date                                  date            
,collateral_iso_country_code                               string          
,collateral_iso_country_code_exists_edm                    boolean        COMMENT "True if Three digit Country code exixts in EDM Country else False"
,collateral_iso_currency                                   string          
,collateral_iso_currency_exists_edm                        boolean        COMMENT "True if curreny exixts in EDM Currency else False"
,edm_fx_mid_rate_market_value_exists					   boolean        COMMENT  "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_market_value				               decimal(38,12) COMMENT  "Midrate from EDM Fxrate if exixts  else NULL"
,collateral_market_value_gbp                               decimal(38,2)  COMMENT  "Midrate * edm_fx_mid_rate_market_value  NULL if midrate is NULL"
,collateral_custodian_lei                                  string          
,edm_collateral_custodian_full_name                        string         COMMENT  "LEI Full Name from EDM Party"               
,edm_collateral_custodian_ultimate_parent_full_name        string         COMMENT  "LEI Parent Full Name from EDM Party"
,scenario_id                                               int
,collateral_stressed_scenario_value                        decimal(38,2)
,collateral_stressed_scenario_value_gbp                    decimal(38,2)  COMMENT "Midrate * collateral_stressed_scenario_value  NULL if midrate is NULL"
,unique_id                                                 string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                    date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                      date           COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
 ccp_lei                                                   string COMMENT "From reportingheader "
,reference                                                 string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                   int    COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");