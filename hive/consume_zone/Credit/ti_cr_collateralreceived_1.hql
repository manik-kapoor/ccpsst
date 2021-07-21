USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_collateralreceived_1(
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,collateral_type                                    string          COMMENT "The type of collateral provided"
,collateral_type_other                              string          COMMENT "Additional information if collateral type is other"
,collateral_isin                                    string          COMMENT "An identifier for the provided collateral"
,collateral_country_iso_code                        string          COMMENT "The ISO 3-letter country code of the country of issue of the collateral if the collateral type provided in collateral_maturity_date is GBND , NA if SBND, CASH, GOLD, CVM, NLV or OTHR"
,collateral_country_iso_code_exists_edm             boolean         COMMENT "Boolean value for ISO currency exists in EDM"
,collateral_maturity_date                           date            COMMENT "The maturity of the collateral provided"
,collateral_custodian_lei                           string          COMMENT "The LEI of the custodian of the collateral"
,edm_collateral_custodian_full_name                 string          COMMENT "from EDM Party Fullname"
,edm_collateral_custodian_ultimateparent_full_name  string          COMMENT "from EDM Party Ultimate parent Fullname "
,collateral_iso_currency                            string          COMMENT "The currency of the cash collateral posted"
,collateral_iso_currency_exists_edm                 boolean         COMMENT "Boolean value for  currency exists in EDM"
,collateral_market_value                            decimal(38,2)   COMMENT "The market value of the collateral as calculated by the CCP at end-of-day on the reference date"
,collateral_cover_value                             decimal(38,2)   COMMENT "The post-haircut value of the collateral calculated by the CCP at end-of-day on the reference date"
,edm_fx_mid_rate_exists                             boolean         COMMENT "check in EDM fx_rates if currecy exists - True if exixts else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "If currcny exists in EDM fxrate get the mid_rate else NULL"
,collateral_market_value_gbp                        decimal(38,2)   COMMENT "if currecny exists in EDM fxrate then collateral_market_value * edm_fx_mid_rate else NULL"
,collateral_cover_value_gbp                         decimal(38,2)   COMMENT "if currecny exists in EDM fxrate then collateral_cover_value * edm_fx_mid_rate else NULL"
,collateral_permitted_usage                         string          COMMENT "The source of liquidity requirements for which the CCP’s rulebook permits it to use the collateral in order to generate liquidity in the event of default"
,collateral_first_usable_date                       date            COMMENT "The date at which the CCP could first operationally utilise the collateral to generate liquidity in the event of default on the morning of T+1"
,scenario_id                                        int             COMMENT "Stress test scenario id, this is to allow for multiple scenario's values to be submitted"
,collateral_stressed_scenario_value                 decimal(38,2)   COMMENT "The value of the collateral under the market scenario"
,collateral_stressed_scenario_value_gbp             decimal(38,2)   COMMENT "if currecny exists in EDM fxrate then collateral_stressed_scenario_value * edm_fx_mid_rate else NULL"
,unique_id                                           string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,collateral_type');