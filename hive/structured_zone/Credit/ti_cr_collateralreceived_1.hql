USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_collateralreceived_1(
account_id                             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,collateral_type                        string          COMMENT "The type of collateral provided"
,collateral_type_other                  string          COMMENT "Additional information if collateral type is other"
,collateral_isin                        string          COMMENT "An identifier for the provided collateral"
,collateral_country_iso_code            string          COMMENT "The ISO 3-letter country code of the country of issue of the collateral if the collateral type provided in collateral_maturity_date is GBND , NA if SBND, CASH, GOLD, CVM, NLV or OTHR"
,collateral_maturity_date               date            COMMENT "The maturity of the collateral provided"
,collateral_custodian_lei               string          COMMENT "The LEI of the custodian of the collateral"
,collateral_iso_currency                string          COMMENT "The currency of the cash collateral posted"
,collateral_market_value                decimal(38,2)   COMMENT "The market value of the collateral as calculated by the CCP at end-of-day on the reference date"
,collateral_cover_value                 decimal(38,2)   COMMENT "The post-haircut value of the collateral calculated by the CCP at end-of-day on the reference date"
,collateral_permitted_usage             string          COMMENT "The source of liquidity requirements for which the CCP’s rulebook permits it to use the collateral in order to generate liquidity in the event of default"
,collateral_first_usable_date           date            COMMENT "The date at which the CCP could first operationally utilise the collateral to generate liquidity in the event of default on the morning of T+1"
,scenario_id                            int             COMMENT "Stress test scenario id, this is to allow for multiple scenario's values to be submitted"
,collateral_stressed_scenario_value     decimal(38,2)   COMMENT "The value of the collateral under the market scenario"
,unique_id                               string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                 date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                               string          COMMENT "From reportingheader "
,reference                             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');