CREATE DATABASE IF NOT EXISTS boe_{env}_ccpsst;
CREATE DATABASE IF NOT EXISTS boe_{env}_ccpsst_refined;
CREATE DATABASE IF NOT EXISTS boe_{env}_ccpsst_consume;

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_1(
defaultfund                                   string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice                              string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                           string          COMMENT "The LEI of the clearing member"
,edm_clearingmember_full_name                 string          COMMENT "Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name  string          COMMENT "Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                 string          COMMENT "The type of clearing account"
,otheraccount_type                            string          COMMENT "Additional information on account type"
,account_id                                   string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,initialmargin_iso_currency                   string          COMMENT "The initial margin currency of the account"
,initialmargin_iso_currency_exists_edm        boolean         COMMENT "Boolean value for ISO Currency exists in EDM"
,scenario_id                                  int             COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,profit_and_loss_scenario_amount              decimal(38,2)  COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,edm_fx_mid_rate_exists                       boolean         COMMENT "check in EDM fx_rates if currecy exists - True if exixts else False"
,edm_fx_mid_rate                              decimal(38,12)  COMMENT "If currcny exists in EDM fxrate get the mid_rate else NULL"
,profit_and_loss_scenario_amount_gbp          decimal(38,2)   COMMENT "if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate"
,profit_and_loss_date                         date            COMMENT "The date on which the P/L is realised"
,unique_id                                    string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                 string
)
PARTITIONED BY (
ccp_lei                                       string          COMMENT "From reportingheader"
,reference                                    string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                      int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name');

USE boe_{env}_ccpsst_consume;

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

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_cr_defaultfundcontribution_1
(
clearingmember_lei                                      string
,edm_clearingmember_full_name                           string
,edm_clearingmember_ultimateparent_full_name            string
,iso_currency                                           string
,iso_currency_exists_edm                                boolean
,defaultfund                                            string
,defaultfund_contribution_value                         decimal(38,2)
,edm_fx_mid_rate_exists                                 boolean        COMMENT "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                                        decimal(38,12)
,defaultfund_contribution_value_gbp                     decimal(38,2)
,unique_id                                              string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                 date           COMMENT "This is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                   date           COMMENT "This is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei                                                 string         COMMENT "This is from reportingheader table"
,reference                                              string         COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                int            COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    "orc.compress"="SNAPPY",
    'orc.bloom.filter.columns'='edm_ccp_name, defaultfund');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_credit_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_product,category');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fixed_income_1 (
iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,sub_asset_class          string          COMMENT "CDS Type - Index or Single Name"
,curve_type               string          COMMENT "Interest rate curve type"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)             COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)             COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)             COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)             COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)             COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string          COMMENT "Unique ID generated for each row in "
,reporting_period_start   date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string          COMMENT "From reportingheader "
,reference               string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_asset_class');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_other_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_bonds_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,bond_maturity            date              COMMENT "date of bond maturity"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)     COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)     COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)     COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)     COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)     COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_bonds_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists in EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,isin                                               string          COMMENT "ISIN"
,bond_maturity                                      date          COMMENT "date of bond maturity"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_metals_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equities_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,isin                                               string          COMMENT "ISIN"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_credit_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_asset_class                                    string          COMMENT "CDS Type - Index or Single Name"
,category                                           string          COMMENT "Index series or Single name category"
,underlying_name                                    string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_asset_class,category');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_agricultural_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY",
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_other_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_freight_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                                        string           COMMENT "Type of non-VM margin"
,additional_margin_or_other_type                    string           COMMENT "Additional information on margin type"
,requirement_iso_currency                           string           COMMENT "Currency in which the margin is payable"
,requirement_iso_currency_exists_edm                boolean          COMMENT "Boolean value for Currency exists i n EDM"
,requirement_amount                                 decimal(38,2)    COMMENT "Required margin"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,requirement_amount_gbp                             decimal(38,2)    COMMENT "Midrate * requirement_amount  NULL if midrate is NULL"
,cross_default_fund_offset                          boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
,unique_id                                          string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date             COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader"
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY",
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,,edm_clearingmember_ultimateparent_full_name,margin_type');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_emissions_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fx_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,delivery                                           string          COMMENT "FX delivery"
,sub_product                                        string          COMMENT "sub-product/product name"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_skininthegame_1 (
 defaultfund                string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice            string          COMMENT "The CCP's unique internal identifier for the clearing service Where the default fund covers a single clearing service report the same internal identifier for the default funds"
,iso_currency               string          COMMENT "The 3-digit ISO currency code"
,iso_currency_exists_edm    boolean         COMMENT "Check in EDM ID currency existins in table Currency"
,sitg_amount                decimal(38,2)   COMMENT "Skin-in-the-game provided by CCP for a given service"
,edm_fx_mid_rate_exists     boolean         COMMENT "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate            decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,sitg_amount_gbp            decimal(38,2)   COMMENT "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader"
,reporting_period_end       date           COMMENT "From reportingheader"
,edm_ccp_name               string )
PARTITIONED BY (
ccp_lei                     string          COMMENT "From reportingheader"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_ccpmemberentities_1(
entity_fullname                               string    COMMENT "The full name of the legal entity"
,entity_lei                                   string    COMMENT "The LEI of the legal entity reported"
,edm_entity_fullname                          string    COMMENT "Entity full name from party table"
,ultimateparent_fullname                      string    COMMENT "The full name of the ultimate parent of the legal entity"
,ultimateparent_lei                           string    COMMENT "The LEI of the ultimate parent of the legal entity"
,edm_ultimateparent_fullname                  string    COMMENT "The full name of the ultimate parent from EDM Party table"
,edm_legal_jurisdiction                       string    COMMENT "Legal Juridication fron EDM Party table"
,ccp_cm_credit_rating                         string    COMMENT "From CCP Clearing Member table column credit quality "
,clearingmember_flag                          boolean   COMMENT "TRUE if the entity LEI is a clearing member  services, FALSE otherwise"
,investment_agent_flag                        boolean   COMMENT "TRUE if the entity LEI is a investment agent service , FALSE otherwise"
,investment_counterparty_flag                 boolean   COMMENT "TRUE if the entity LEI is a investment counterparty services, FALSE otherwise"
,paymentbank_flag                             boolean   COMMENT "TRUE if the entity LEI is a payment bank services,, FALSE otherwise."
,custodian_flag                               boolean   COMMENT "TRUE if the entity LEI is a custodian services, FALSE otherwise"
,committed_secured_liquidityprovider_flag     boolean   COMMENT "TRUE if the CCP maintains a committed secured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_secured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a uncommitted secured liquidity arrangement with the entity ,FALSE otherwise"
,committed_unsecured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a committed unsecured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_unsecured_liquidityprovider_flag boolean   COMMENT "TRUE if the CCP maintains a uncommitted unsecured liquidity arrangement with the entity ,FALSE otherwise"
,committed_fxprovider_flag                    boolean   COMMENT "TRUE if the CCP maintains a committed FX arrangements  liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_fxprovider_flag                  boolean   COMMENT "TRUE if the CCP maintains a uncommitted FX arrangementsliquidity arrangement with the entity ,FALSE otherwise"
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                 string
)
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                  string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                    int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,edm_ultimateparent_fullname');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_oil_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_freight_1 (
defaultfund                                        string           COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_coal_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fixed_income_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_asset_class                                    string          COMMENT "Type of Fixed Income instrument"
,curve_type                                         string          COMMENT "Interest rate curve type"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT  "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_asset_class');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fx_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equity_derivative_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,market_capitalisation                              string          COMMENT "Size of capitalisation"
,isin_or_index                                      string          COMMENT "ISIN or index"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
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
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_agricultural_1 (
 iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,transaction_type         string          COMMENT "Transaction Type"
,sub_product              string          COMMENT "sub-product/product name"
,delivery_type            string          COMMENT "Cash or physical delivery"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string          COMMENT "Unique ID generated for each row in "
,reporting_period_start   date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                   string              COMMENT "From reportingheader "
,reference                string             COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                  int                COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;
CREATE TABLE IF NOT EXISTS ti_cr_account_position_energy_coal_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equities_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_oil_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equity_derivative_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,market_capitalisation  string          COMMENT "Size of capitalisation"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,sub_product');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_power_of_assessment_1(
 clearing_member_lei                                       string
,edm_clearing_member_full_name                             string
,edm_clearing_member_ultimateparent_full_name            string
,default_fund                                              string
,clearing_service                                          string
,percentage_of_df_callable_per_one_member_default          int            COMMENT "Percentage of DF callable per default"
,poa_per_member_capped_at_member_loss_over_resources       boolean        COMMENT "PoA per member capped at member loss over resources "
,maximum_number_of_poa_calls_in_st_period                  int            COMMENT "Maximum number of calls in the observation period"
,unique_id                                                 string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                    date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                      date           COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                                  string         COMMENT "From reportingheader "
,reference                                                string         COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                  int            COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_cr_reportingheader_1(
  ccp_name string COMMENT 'Name of CCP',
   edm_ccp_name string COMMENT 'LEI FUll Name from EDM - MOSR DB Party table in HUB',
   reporting_period_start date COMMENT 'Stress test period Start date',
   reporting_period_end date COMMENT 'Stress test period End date',
   data_file_name string COMMENT 'XML file name created in HUB',
   load_timestamp timestamp COMMENT 'Execution time in HUB',
   unique_id string COMMENT 'Unique ID generated for each row in HUB')
 PARTITIONED BY (
   ccp_lei string COMMENT 'LEI ID for CCP',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
STORED AS ORC
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_emissions_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,defaultfund,edm_clearingmember_ultimateparent_full_name,transaction_type,sub_product');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_metals_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');
USE boe_{env}_ccpsst_consume;

 CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1(
   liquidity_facilities_id string,
   liquidity_provider_na_flag string,
   liquidity_provider_lei string,
   liquidity_provider_full_name string,
   liquidity_provider_ultimate_parent_full_name string,
   commitment_type string,
   security_type string,
   liquidity_term string,
   first_usable_date date,
   iso_currency_obtained string,
   iso_currency_obtained_exists_edm boolean,
   cash_iso_currency_provided string,
   cash_iso_currency_provided_exists_edm boolean,
   collateral_provided_iso_countrycodes string,
   collateral_provided_iso_countrycode_exists_edm boolean,
   exclusive boolean,
   liquidity_amount_gbp decimal(38,2),
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
   'orc.compress'='SNAPPY',
   'orc.bloom.filter.columns'='edm_ccp_name,liquidity_term');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
  ccp_name string COMMENT 'Name of CCP',
   edm_ccp_name string COMMENT 'LEI FUll Name from EDM - MOSR DB Party table in HUB',
   reporting_period_start date COMMENT 'Stress test period Start date',
   reporting_period_end date COMMENT 'Stress test period End date',
   data_file_name string COMMENT 'XML file name created in HUB',
   load_timestamp timestamp COMMENT 'Execution time in HUB',
   unique_id string COMMENT 'Unique ID generated for each row in HUB')
 PARTITIONED BY (
   ccp_lei string COMMENT 'LEI ID for CCP',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
STORED AS ORC
TBLPROPERTIES (
'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_cashpaymentsreceipts_1
(
defaultfund                                              string         comment "From Table B"
,clearingservice                                         string         comment "From Table B"
,clearingmember_lei                                      string         comment "From Table B"
,edm_clearingmember_full_name                            string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name             string         comment "From Table B"
,account_type                                            string         comment "From Table B"
,otheraccount_type                                       string         comment "From Table B"
,payment_receipt_date                                     date
,account_id                                                 string
,flow_type                                                 string
,direction                                                 string
,iso_currency                                             string
,iso_currency_exists_edm                                 boolean       comment "Check on EDM Currency True if Currecnt exists False if not"
,associated_paymentbank_na_flag                             String
,associated_paymentbank_lei                                 string
,edm_associated_paymentbank_full_name                    string
,edm_associated_paymentbank_ultimate_parent_full_name   string
,backup_paymentbank_na_flag                                string
,backup_paymentbank_lei                                    string
,edm_backup_paymentbank_full_name                        string
,edm_backup_paymentbank_ultimate_parent_full_name       string
,scenario_id                                            int
,payment_receipt_amount                                    decimal(38,2)
,edm_fx_mid_rate_exists                                    boolean        comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                                            decimal(38,12)
,payment_receipt_amount_gbp                              decimal(38,2)
,unique_id                                                string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                                  date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                    date       comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei                                                    string comment "this is from reportingheader table"
,reference                                                string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,defaultfund');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1
(
entity_full_name                                  string
,entity_lei                                      string
,edm_entity_full_name                          string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,ultimateparent_full_name                      string
,ultimateparent_lei                              string
,edm_ultimateparent_full_name                  string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,clearingmember_flag                          boolean
,investment_agent_flag                          boolean
,investment_counterparty_flag                  boolean
,paymentbank_flag                              boolean
,custodian_flag                                  boolean
,committed_secured_liquidityprovider_flag      boolean
,uncommitted_secured_liquidityprovider_flag      boolean
,committed_unsecured_liquidityprovider_flag      boolean
,uncommitted_unsecured_liquidityprovider_flag boolean
,committed_fxprovider_flag                      boolean
,uncommitted_fxprovider_flag                  boolean
,unique_id                                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                          date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                          date       comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string  comment 'LEI FULL Name from EDM'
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
    'orc.bloom.filter.columns'='edm_ccp_name,file_name');

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_reverserepoinvestments_1
(
unique_instrument_id                                       int
,reverserepo_trade_id                                       string
,reverserepo_type                                           string
,reverserepo_collateral_type                               string
,reverserepo_counterparty_lei                               string
,edm_reverserepo_counterparty_full_name                    string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_counterparty_ultimate_parent_full_name    string         comment "LEI Parent Full Name from EDM Party"
,reverserepo_investmentagent_na_flag                       String
,reverserepo_investmentagent_lei                           string
,edm_reverserepo_investmentagent_full_name                 string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_investmentagent_ultimate_parent_full_name string         comment "LEI Parent Full Name from EDM Party"
,settlement_status_flag                                       boolean
,settlement_dateleg_1                                       date
,settlement_dateleg_2                                       date
,cash_iso_currency                                           string
,cash_iso_currency_exists_edm                              boolean        comment "True if curreny exixts in EDM Currency else False"
,cash_amountleg_1                                           decimal(38,2)
,cash_amountleg_2                                           decimal(38,2)
,edm_fx_mid_rate_leg_exists                               boolean        comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_leg                                       decimal(38,12) comment "Midrate from EDM Fxrate if exixts  else NULL"
,cash_amountleg_1_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,cash_amountleg_2_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,collateral_isin                                           string
,collateral_maturity_date                                   date
,collateral_iso_country_code                               string
,collateral_iso_country_code_exists_edm                    boolean        comment "True if Three digit Country code exixts in EDM Country else False"
,collateral_iso_currency                                   string
,collateral_iso_currency_exists_edm                        boolean        comment "True if curreny exixts in EDM Currency else False"
,collateral_market_value                                   decimal(38,2)
,edm_fx_mid_rate_market_value_exists                       boolean         comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_market_value                               decimal(38,12)  comment "Midrate from EDM Fxrate if exixts  else NULL"
,collateral_market_value_gbp                               decimal(38,2)   comment "Midrate * edm_fx_mid_rate_market_value  NULL if midrate is NULL"
,collateral_custodian_lei                                   string
,edm_collateral_custodian_full_name                        string          comment "LEI Full Name from EDM Party"
,edm_collateral_custodian_ultimate_parent_full_name        string          comment "LEI Parent Full Name from EDM Party"
,scenario_id                                               int
,collateral_stressed_scenario_value                           decimal(38,2)
,collateral_stressed_scenario_value_gbp                    decimal(38,2) comment "Midrate * collateral_stressed_scenario_value  NULL if midrate is NULL"
,unique_id                                                   string        comment "Unique ID generated for each row in HUB"
,reporting_period_start                                       date          comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                       date          comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                              string        comment "EDM Party CCP Full Name"
)
partitioned  by
(
ccp_lei                                    string comment "this is from reportingheader table"
,reference                                string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,reverserepo_type');

USE boe_{env}_ccpsst_consume;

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

USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_operationalrequirements_1(
   payment_name string,
   requirement_category string,
   payment_date date,
   iso_currency string,
   iso_currency_exists_edm boolean,
   currency_amount decimal(38,2),
   edm_fx_mid_rate decimal(38,12),
   edm_fx_mid_rate_exists boolean COMMENT 'TRUE if edm_fx_mid_rate got a value, FALSE otherwise',
   currency_amount_gbp decimal(38,2),
   load_time timestamp COMMENT 'Execution time in HUB',
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
TBLPROPERTIES (
   'orc.bloom.filter.columns'='edm_ccp_name,file_name,payment_name',
   'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1
(
 defaultfund                                      string
,clearingservice                              string
,clearingmember_lei                              string
,edm_clearingmember_full_name                  string           comment 'EDM Party table Full Name'
,edm_clearingmember_ultimateparent_full_name   string           comment 'EDM Party table Full Name'
,account_type                                  string
,otheraccount_type                              string
,account_id                                      string
,initialmargin_iso_currency                      string
,initialmargin_iso_currency_exists_edm          boolean          comment 'Check in EDM Currency table True if currecny exists False if not'
,scenario_id                                  int
,profit_and_loss_scenario_amount              decimal(38,2)
,edm_fx_mid_rate_exists                       boolean          comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                              decimal(38,12)   comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,profit_and_loss_scenario_amount_gbp          decimal(38,2)    comment 'if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate'
,profit_and_loss_date                          date
,unique_id                                      string           comment 'Unique ID generated for each row in HUB'
,reporting_period_start                          date                comment 'this is from reportingheader table - format YYYY-MM-DD'
,reporting_period_end                          date                comment 'this is from reportingheader table - format YYYY-MM-DD'
,edm_ccp_name                                 string           comment 'from header table'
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
    'orc.bloom.filter.columns'='edm_ccp_name,defaultfund');
USE boe_{env}_ccpsst_consume;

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
USE boe_{env}_ccpsst_consume;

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
USE boe_{env}_ccpsst_consume;

CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei                              string
,edm_clearingmember_full_name                  string
,edm_clearingmember_ultimateparent_full_name   string
,iso_currency                                  string
,iso_currency_exists_edm                       boolean
,defaultfund                                  string
,defaultfund_contribution_value                  decimal(38,2)
,edm_fx_mid_rate_exists                          boolean        comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                              decimal(38,12)
,defaultfund_contribution_value_gbp              decimal(38,2)
,unique_id                                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                        date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                          date       comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string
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
    'orc.bloom.filter.columns'='edm_ccp_name,defaultfund');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_1(
 defaultfund                                  string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice                              string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                           string          COMMENT "The LEI of the clearing member"
,edm_clearingmember_full_name                 string          COMMENT "Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name string          COMMENT "Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                 string          COMMENT "The type of clearing account"
,otheraccount_type                            string          COMMENT "Additional information on account type"
,account_id                                   string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,initialmargin_iso_currency                   string          COMMENT "The initial margin currency of the account"
,initialmargin_iso_currency_exists_edm        boolean         COMMENT "Boolean value for ISO Currency exists in EDM"
,scenario_id                                  int             COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,profit_and_loss_scenario_amount              decimal(38,2)  COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,edm_fx_mid_rate_exists                       boolean         COMMENT 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                              decimal(38,12)  COMMENT 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,profit_and_loss_scenario_amount_gbp          decimal(38,2)   COMMENT 'if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate'
,profit_and_loss_date                         date            COMMENT "The date on which the P/L is realised"
,unique_id                                    string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                 string )
PARTITIONED BY (
ccp_lei                                       string          COMMENT "From reportingheader"
,reference                                    string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                      int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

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
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_cr_defaultfundcontribution_1
(
clearingmember_lei				              string
,edm_clearingmember_full_name                  string
,edm_clearingmember_ultimateparent_full_name   string
,iso_currency					              string
,iso_currency_exists_edm                       boolean
,defaultfund					              string
,defaultfund_contribution_value               decimal(38,2)
,edm_fx_mid_rate_exists                       boolean       comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                              decimal(38,12)
,defaultfund_contribution_value_gbp           decimal(38,2)
,unique_id                                    string         comment "Unique ID generated for each row in HUB"
,reporting_period_start                       date           comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                         date           comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string
)
partitioned  by
(
ccp_lei                                       string comment "this is from reportingheader table"
,reference                                    string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                      int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_credit_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fixed_income_1 (
iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,sub_asset_class          string          COMMENT "CDS Type - Index or Single Name"
,curve_type               string          COMMENT "Interest rate curve type"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string          COMMENT "Unique ID generated for each row in "
,reporting_period_start   date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string          COMMENT "From reportingheader "
,reference               string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_other_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_bonds_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,bond_maturity            date              COMMENT "date of bond maturity"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_bonds_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists in EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,isin                                               string          COMMENT "ISIN"
,bond_maturity                                      date          COMMENT "date of bond maturity"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_metals_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equities_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,isin                                               string          COMMENT "ISIN"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_credit_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_asset_class                                    string          COMMENT "CDS Type - Index or Single Name"
,category                                           string          COMMENT "Index series or Single name category"
,underlying_name                                    string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_agricultural_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_other_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_freight_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                                        string           COMMENT "Type of non-VM margin"
,additional_margin_or_other_type                    string           COMMENT "Additional information on margin type"
,requirement_iso_currency                           string           COMMENT "Currency in which the margin is payable"
,requirement_iso_currency_exists_edm                boolean          COMMENT "Boolean value for Currency exists i n EDM"
,requirement_amount                                 decimal(38,2)    COMMENT "Required margin"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,requirement_amount_gbp                             decimal(38,2)    COMMENT "Midrate * requirement_amount  NULL if midrate is NULL"
,cross_default_fund_offset                          boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
,unique_id                                          string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date             COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader"
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_emissions_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fx_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,delivery                                           string          COMMENT "FX delivery"
,sub_product                                        string          COMMENT "sub-product/product name"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_skininthegame_1 (
 defaultfund                string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice            string          COMMENT "The CCP's unique internal identifier for the clearing service Where the default fund covers a single clearing service report the same internal identifier for the default funds"
,iso_currency               string          COMMENT "The 3-digit ISO currency code"
,iso_currency_exists_edm    boolean         COMMENT "Check in EDM ID currency existins in table Currency"
,sitg_amount                decimal(38,2)   COMMENT "Skin-in-the-game provided by CCP for a given service"
,edm_fx_mid_rate_exists     boolean         COMMENT "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate            decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,sitg_amount_gbp            decimal(38,2)    COMMENT "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader"
,reporting_period_end       date           COMMENT "From reportingheader"
,edm_ccp_name               string )
PARTITIONED BY (
ccp_lei                     string          COMMENT "From reportingheader"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_ccpmemberentities_1(
 entity_fullname                              string    COMMENT "The full name of the legal entity"
,entity_lei                                   string    COMMENT "The LEI of the legal entity reported"
,edm_entity_fullname                          string    COMMENT "Entity full name from party table"
,ultimateparent_fullname                      string    COMMENT "The full name of the ultimate parent of the legal entity"
,ultimateparent_lei                           string    COMMENT "The LEI of the ultimate parent of the legal entity"
,edm_ultimateparent_fullname                  string    COMMENT "The full name of the ultimate parent from EDM Party table"
,edm_legal_jurisdiction                       string    COMMENT "Legal Juridication fron EDM Party table"
,ccp_cm_credit_rating                         string    COMMENT "From CCP Clearing Member table column credit quality "
,clearingmember_flag                          boolean   COMMENT "TRUE if the entity LEI is a clearing member  services, FALSE otherwise"
,investment_agent_flag                        boolean   COMMENT "TRUE if the entity LEI is a investment agent service , FALSE otherwise"
,investment_counterparty_flag                 boolean   COMMENT "TRUE if the entity LEI is a investment counterparty services, FALSE otherwise"
,paymentbank_flag                             boolean   COMMENT "TRUE if the entity LEI is a payment bank services,, FALSE otherwise."
,custodian_flag                               boolean   COMMENT "TRUE if the entity LEI is a custodian services, FALSE otherwise"
,committed_secured_liquidityprovider_flag     boolean   COMMENT "TRUE if the CCP maintains a committed secured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_secured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a uncommitted secured liquidity arrangement with the entity ,FALSE otherwise"
,committed_unsecured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a committed unsecured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_unsecured_liquidityprovider_flag boolean   COMMENT "TRUE if the CCP maintains a uncommitted unsecured liquidity arrangement with the entity ,FALSE otherwise"
,committed_fxprovider_flag                    boolean   COMMENT "TRUE if the CCP maintains a committed FX arrangements  liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_fxprovider_flag                  boolean   COMMENT "TRUE if the CCP maintains a uncommitted FX arrangementsliquidity arrangement with the entity ,FALSE otherwise"
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_oil_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_freight_1 (
defaultfund                                        string           COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_coal_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fixed_income_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_asset_class                                    string          COMMENT "Type of Fixed Income instrument"
,curve_type                                         string          COMMENT "Interest rate curve type"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT  "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fx_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equity_derivative_1 (
defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name        string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,sub_product                                        string          COMMENT "sub-product/product name"
,market_capitalisation                              string          COMMENT "Size of capitalisation"
,isin_or_index                                      string          COMMENT "ISIN or index"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                           decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "From reportingheader "
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_agricultural_1 (
 iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,transaction_type         string          COMMENT "Transaction Type"
,sub_product              string          COMMENT "sub-product/product name"
,delivery_type            string          COMMENT "Cash or physical delivery"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string          COMMENT "Unique ID generated for each row in "
,reporting_period_start   date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                   string              COMMENT "From reportingheader "
,reference                string             COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                  int                COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;
CREATE TABLE IF NOT EXISTS ti_cr_account_position_energy_coal_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                             date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                             string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference                                          string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                            int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equities_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_oil_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equity_derivative_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,market_capitalisation  string          COMMENT "Size of capitalisation"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_power_of_assessment_1(
 clearing_member_lei                                       string
,edm_clearing_member_full_name                             string
,edm_clearing_member_ultimateparent_full_name            string
,default_fund                                              string
,clearing_service                                          string
,percentage_of_df_callable_per_one_member_default          int            COMMENT "Percentage of DF callable per default"
,poa_per_member_capped_at_member_loss_over_resources       boolean        COMMENT "PoA per member capped at member loss over resources "
,maximum_number_of_poa_calls_in_st_period                  int            COMMENT "Maximum number of calls in the observation period"
,unique_id                                                 string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                    date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                      date           COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                                  string         COMMENT "From reportingheader "
,reference                                                string         COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                  int            COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_cr_reportingheader_1(
 ccp_lei	              string         comment 'LEI ID of CCP'
,ccp_name				  string         comment 'LEI Name  of CCP'
,edm_ccp_name             string         comment 'LEI FUll Name from EDM - MOSR DB Party table in HUB'
,reporting_period_start   date           comment 'Stress test period Start date'
,reporting_period_end	  date           comment 'Stress test period End date'
,data_file_name			  string         comment "XML file name created in HUB"
,load_timestamp		  timestamp      comment "Execution time in HUB"
,unique_id				  string         comment "Unique ID generated for each row in HUB"
,reference                string         comment "From BEEDS manifest"
,version				  int            comment "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_emissions_1 (
 defaultfund                                        string          COMMENT "From table Clearing member Accounts - The CCP's unique internal identifier for the default fund"
,clearingservice                                    string          COMMENT "From table Clearing member Accounts - The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                 string          COMMENT "From table Clearing member Accounts - The LEI of the clearing member"
,edm_clearingmember_full_name                       string          COMMENT "From table Clearing member Accounts - Clearing Member Full name from EDM party table"
,edm_clearingmember_ultimateparent_full_name       string          COMMENT "From table Clearing member Accounts - Clearing Member Ultimate parent Full name from EDM party table"
,account_type                                       string          COMMENT "From table Clearing member Accounts - The type of clearing account"
,otheraccount_type                                  string          COMMENT "From table Clearing member Accounts - Additional information on account type"
,account_id                                         string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency                                       string          COMMENT "Currency in which the value and daily average are expressed"
,iso_currency_exists_edm                            boolean         COMMENT "Boolean value for Currency exists i n EDM"
,product_class                                      string          COMMENT "Product class of the instrument/contract"
,transaction_type                                   string          COMMENT "Transaction Type"
,sub_product                                        string          COMMENT "sub-product/product name"
,delivery_type                                      string          COMMENT "Cash or physical delivery"
,maturity_bucket                                    string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type                                         string          COMMENT "absolute position value or sensitivity"
,value                                              decimal(38,2)   COMMENT "Value according to value type"
,edm_fx_mid_rate_exists                             boolean          COMMENT "True if fxmidrate exists in EDM fxrates else False"
,edm_fx_mid_rate                                    decimal(38,12)  COMMENT "Midrate from EDM Fxrate if exixts  else NULL"
,value_gbp                                          decimal(38,2)    COMMENT "Midrate * value  NULL if midrate is NULL"
,daily_average                                      decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days                                          decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id                                          string          COMMENT "Unique ID generated for each row in "
,reporting_period_start                             date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                               date            COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_metals_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1(
   liquidity_facilities_id string,
   liquidity_provider_na_flag string,
   liquidity_provider_lei string,
   liquidity_provider_full_name string,
   liquidity_provider_ultimate_parent_full_name string,
   commitment_type string,
   security_type string,
   liquidity_term string,
   first_usable_date date,
   iso_currency_obtained string,
   iso_currency_obtained_exists_edm boolean,
   cash_iso_currency_provided string,
   cash_iso_currency_provided_exists_edm boolean,
   collateral_provided_iso_countrycodes string,
   collateral_provided_iso_countrycode_exists_edm boolean,
   exclusive boolean,
   liquidity_amount_gbp decimal(38,2),
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
ccp_lei	                string         comment 'LEI ID of CCP',
ccp_name                string         comment 'LEI Name  of CCP',
edm_ccp_name            string         comment 'LEI FUll Name from EDM - MOSR DB Party table in HUB',
reporting_period_start  date           comment 'Stress test period Start date',
reporting_period_end    date           comment 'Stress test period End date',
data_file_name          string         comment "XML file name created in HUB",
load_timestamp          timestamp      comment "Execution time in HUB",
unique_id               string        comment "Unique ID generated for each row in HUB",
reference               string        comment "From BEEDS manifest file- for unique idenfication of submission",
version                 int           comment "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_cashpaymentsreceipts_1
(
defaultfund                                              string         comment "From Table B"
,clearingservice                                         string         comment "From Table B"
,clearingmember_lei                                      string         comment "From Table B"
,edm_clearingmember_full_name                             string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name              string         comment "From Table B"
,account_type                                            string         comment "From Table B"
,otheraccount_type                                       string         comment "From Table B"
,payment_receipt_date			                         date
,account_id						                         string
,flow_type						                         string
,direction						                         string
,iso_currency					                         string
,iso_currency_exists_edm                                 boolean       comment "Check on EDM Currency True if Currecnt exists False if not"
,associated_paymentbank_na_flag	                         String
,associated_paymentbank_lei		                         string
,edm_associated_paymentbank_full_name                    string
,edm_associated_paymentbank_ultimate_parent_full_name   string
,backup_paymentbank_na_flag		                        string
,backup_paymentbank_lei			                        string
,edm_backup_paymentbank_full_name                        string
,edm_backup_paymentbank_ultimate_parent_full_name       string
,scenario_id					                        int
,payment_receipt_amount			                        decimal(38,2)
,edm_fx_mid_rate_exists                                 boolean  comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                                        decimal(38,12)
,payment_receipt_amount_gbp                             decimal(38,2)
,unique_id                                              string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                 date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                   date      comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei                                                 string comment "this is from reportingheader table"
,reference                                              string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1
(
entity_full_name								  string
,entity_lei									  string
,edm_entity_full_name                          string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,ultimateparent_full_name					  string
,ultimateparent_lei							  string
,edm_ultimateparent_full_name                  string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,clearingmember_flag						  boolean
,investment_agent_flag						  boolean
,investment_counterparty_flag				  boolean
,paymentbank_flag							  boolean
,custodian_flag								  boolean
,committed_secured_liquidityprovider_flag	  boolean
,uncommitted_secured_liquidityprovider_flag	  boolean
,committed_unsecured_liquidityprovider_flag	  boolean
,uncommitted_unsecured_liquidityprovider_flag boolean
,committed_fxprovider_flag					  boolean
,uncommitted_fxprovider_flag	              boolean
,unique_id                                    string  comment "Unique ID generated for each row in HUB"
,reporting_period_start                       date    comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                         date    comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string  comment 'LEI FULL Name from EDM'
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_reverserepoinvestments_1
(
unique_instrument_id					                   int
,reverserepo_trade_id					                   string
,reverserepo_type										   string
,reverserepo_collateral_type			                   string
,reverserepo_counterparty_lei			                   string
,edm_reverserepo_counterparty_full_name                    string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_counterparty_ultimate_parent_full_name    string         comment "LEI Parent Full Name from EDM Party"
,reverserepo_investmentagent_na_flag	                   String
,reverserepo_investmentagent_lei		                   string
,edm_reverserepo_investmentagent_full_name                 string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_investmentagent_ultimate_parent_full_name string         comment "LEI Parent Full Name from EDM Party"
,settlement_status_flag					                   boolean
,settlement_dateleg_1					                   date
,settlement_dateleg_2					                   date
,cash_iso_currency						                   string
,cash_iso_currency_exists_edm                              boolean        comment "True if curreny exixts in EDM Currency else False"
,cash_amountleg_1						                   decimal(38,2)
,cash_amountleg_2						                   decimal(38,2)
,edm_fx_mid_rate_leg_exists                                boolean        comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_leg				                       decimal(38,12) comment "Midrate from EDM Fxrate if exixts  else NULL"
,cash_amountleg_1_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,cash_amountleg_2_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,collateral_isin						                   string
,collateral_maturity_date				                   date
,collateral_iso_country_code			                   string
,collateral_iso_country_code_exists_edm                    boolean        comment "True if Three digit Country code exixts in EDM Country else False"
,collateral_iso_currency				                   string
,collateral_iso_currency_exists_edm                        boolean        comment "True if curreny exixts in EDM Currency else False"
,collateral_market_value				                   decimal(38,2)
,edm_fx_mid_rate_market_value_exists					   boolean         comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_market_value				               decimal(38,12)  comment "Midrate from EDM Fxrate if exixts  else NULL"
,collateral_market_value_gbp                               decimal(38,2)   comment "Midrate * edm_fx_mid_rate_market_value  NULL if midrate is NULL"
,collateral_custodian_lei				                   string
,edm_collateral_custodian_full_name                        string          comment "LEI Full Name from EDM Party"
,edm_collateral_custodian_ultimate_parent_full_name        string          comment "LEI Parent Full Name from EDM Party"
,scenario_id							                   int
,collateral_stressed_scenario_value		                   decimal(38,2)
,collateral_stressed_scenario_value_gbp                    decimal(38,2) comment "Midrate * collateral_stressed_scenario_value  NULL if midrate is NULL"
,unique_id                                                 string        comment "Unique ID generated for each row in HUB"
,reporting_period_start                                    date          comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                                      date          comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                              string        comment "EDM Party CCP Full Name"
)
partitioned  by
(
ccp_lei                                 string comment "this is from reportingheader table"
,reference                              string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_physicalsettlements_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,settlement_date				                   date
,account_id							               string
,isin								               string
,non_isin_identifier				               string
,instrument_main_iso_currency				       string
,instrument_main_iso_currency_exists_edm		   boolean        comment "Check on EDM Currency True if Current exists False if not"
,cashleg_iso_currency				               string
,cashleg_iso_currency_exists_edm		           boolean
,direction_of_settlement_requirement	           string
,cash_amount						               decimal(38,2)
,edm_fx_mid_rate_cashleg_exists                    boolean        comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_cashleg                           decimal(38,12) comment 'If currency exists in EDM fxrate get the mid_rate else NULL'
,cash_amount_gbp                                   decimal(38,2)  comment 'if currency exists in EDM fxrate then cash_amount * edm_fx_mid_rate_cashleg else NULL'
,market_value_of_noncashleg			               decimal(38,2)
,edm_fx_mid_rate_instrument_main_exists		       boolean        comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_instrument_main				   decimal(38,12) comment 'If currency exists in EDM fxrate get the mid_rate else NULL'
,market_value_of_noncashleg_gbp                    decimal(38,2)  comment 'if currency exists in EDM fxrate then market_value_of_noncashleg * edm_fx_mid_rate_isin_main else NULL'
,scenario_id						               int
,value_of_noncashleg_under_scenario	               decimal(38,2)
,value_of_noncashleg_under_scenario_gbp            decimal(38,2)  comment 'if currency exists in EDM fxrate then value_of_noncashleg_under_scenario * edm_fx_mid_rate_isin_main else NULL'
,unique_id                                         string       comment "Unique ID generated for each row in HUB"
,reporting_period_start                            date         comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                              date         comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                      string
)
partitioned  by
(
ccp_lei                 string comment "this is from reportingheader table"
,reference              string comment "From BEEDS manifest file - for unique identification of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_operationalrequirements_1(
   payment_name string,
   requirement_category string,
   payment_date date,
   iso_currency string,
   iso_currency_exists_edm boolean,
   currency_amount decimal(38,2),
   edm_fx_mid_rate decimal(38,12),
   edm_fx_mid_rate_exists boolean COMMENT 'TRUE if edm_fx_mid_rate got a value, FALSE otherwise',
   currency_amount_gbp decimal(38,2),
   unique_id string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   edm_ccp_name string)
 PARTITIONED BY (
   ccp_lei string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version int COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1
(
 defaultfund						              string
,clearingservice					          string
,clearingmember_lei					          string
,edm_clearingmember_full_name                  string           comment 'EDM Party table Full Name'
,edm_clearingmember_ultimateparent_full_name   string           comment 'EDM Party table Full Name'
,account_type						          string
,otheraccount_type					          string
,account_id							          string
,initialmargin_iso_currency			          string
,initialmargin_iso_currency_exists_edm		  boolean          comment 'Check in EDM Currency table True if currecny exists False if not'
,scenario_id						          int
,profit_and_loss_scenario_amount	          decimal(38,2)
,edm_fx_mid_rate_exists                       boolean          comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                              decimal(38,12)   comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,profit_and_loss_scenario_amount_gbp          decimal(38,2)    comment 'if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate'
,profit_and_loss_date				          date
,unique_id							          string           comment 'Unique ID generated for each row in HUB'
,reporting_period_start                       date             comment 'this is from reportingheader table - format YYYY-MM-DD'
,reporting_period_end                         date             comment 'this is from reportingheader table - format YYYY-MM-DD'
,edm_ccp_name                                 string           comment 'from header table'
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_collateralreceived_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,account_id						                   string
,collateral_type				                   string
,collateral_type_other			                   string
,collateral_isin				                   string
,collateral_country_iso_code	                   string
,collateral_country_iso_code_exists_edm            boolean        comment "Check in EDM Country table True if countrycode exists False if not"
,collateral_maturity_date		                   date
,collateral_custodian_lei		                   string
,edm_collateral_custodian_full_name                 string         comment "from EDM Party Fullname get the data from Table A"
,edm_collateral_custodian_ultimateparent_full_name  string          comment "from EDM Party Fullname get the data from Table A"
,collateral_iso_currency		                   string
,collateral_iso_currency_exists_edm                boolean         comment "Check on EDM Currency True if Currecnt exists False if not"
,collateral_market_value		                   decimal(38,2)
,collateral_cover_value			                   decimal(38,2)
,edm_fx_mid_rate_exists                            boolean         comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                                   decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,collateral_market_value_gbp                       decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_market_value * edm_fx_mid_rate else NULL'
,collateral_cover_value_gbp                        decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_cover_value * edm_fx_mid_rate else NULL'
,collateral_permitted_usage		                   string
,collateral_first_usable_date	                   date
,scenario_id					                   int
,collateral_stressed_scenario_value	               decimal(38,2)
,collateral_stressed_scenario_value_gbp            decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_stressed_scenario_value * edm_fx_mid_rate else NULL'
,unique_id                                         string         comment "Unique ID generated for each row in HUB"
,reporting_period_start                            date           comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                              date           comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                      string         comment 'from header table'
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_otherinvestments_1
(
 position_id						                    int
,investment_type					                    string
,investment_agent_lei				                    string
,edm_investment_agent_full_name                          string
,edm_investment_agent_ultimate_parent_full_name         string
,investment_counterparty_lei		                    string
,investment_custodian_lei			                    string
,edm_investment_counterparty_full_name                  string
,edm_investment_counterparty_ultimate_parent_full_name  string
,edm_investment_custodian_full_name                     string
,edm_investment_custodian_ultimate_parent_full_name     string
,investment_isin					                    string
,investment_maturity_date			                    date
,investment_iso_countrycode			                    string
,edm_investment_iso_countrycode_exists_edm              boolean         comment 'True if CountryCode exixts in EDM Country Else False'
,investment_cashvalue_iso_currency	                    string
,investment_cashvalue_iso_currency_exists_edm           boolean         comment 'True if iso exixts in EDM Currency Else False'
,unstressed_value					                    decimal(38,2)
,edm_fx_mid_rate_exists                                 boolean         comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                                        decimal(38,12)  comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,unstressed_value_gbp                                   decimal(38,2)   comment 'if currecny exists in EDM fxrate then unstressed_value * edm_fx_mid_rate'
,scenario_id                                            int
,investment_stressed_scenario_value                     decimal(38,2)
,investment_stressed_scenario_value_gbp                 decimal(38,2)   comment 'if currecny exists in EDM fxrate then investment_stressed_scenario_value * edm_fx_mid_rate'
,unique_id                                              string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                                 date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end				                    date      comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei                 string comment "this is from reportingheader table"
,reference              string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei				              string
,edm_clearingmember_full_name                  string
,edm_clearingmember_ultimateparent_full_name   string
,iso_currency					              string
,iso_currency_exists_edm                       boolean
,defaultfund					              string
,defaultfund_contribution_value	              decimal(38,2)
,edm_fx_mid_rate_exists                       boolean   comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate                              decimal(38,12)
,defaultfund_contribution_value_gbp           decimal(38,2)
,unique_id                                    string   comment "Unique ID generated for each row in HUB"
,reporting_period_start                       date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                         date     comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_1(
defaultfund                                                    string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice                                                string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                             string          COMMENT "The LEI of the clearing member"
,account_type                                                   string          COMMENT "The type of clearing account"
,otheraccount_type                                              string          COMMENT "Additional information on account type"
,account_id                                                     string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,initialmargin_iso_currency                                     string          COMMENT "The initial margin currency of the account"
,scenario_id                                                    int             COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,profit_and_loss_scenario_amount                                decimal(38,2)  COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,profit_and_loss_date                                           date            COMMENT "The date on which the P/L is realised"
,unique_id                                                      string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                         date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                           date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                                       string          COMMENT "From reportingheader"
,reference                                                     string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                       int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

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
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_cr_defaultfundcontribution_1
(
clearingmember_lei              string
,iso_currency                   string
,defaultfund                    string
,defaultfund_contribution_value decimal(38,2)
,unique_id                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start         date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end           date      comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei                         string comment "this is from reportingheader table"
,reference                      string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_credit_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fixed_income_1 (
iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,sub_asset_class          string          COMMENT "CDS Type - Index or Single Name"
,curve_type               string          COMMENT "Interest rate curve type"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string          COMMENT "Unique ID generated for each row in "
,reporting_period_start   date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string          COMMENT "From reportingheader "
,reference               string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_other_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_bonds_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,bond_maturity            date            COMMENT "date of bond maturity"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_bonds_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin                   string          COMMENT "ISIN"
,bond_maturity          date          COMMENT "date of bond maturity"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_metals_1 (
 account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days              decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equities_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin                   string          COMMENT "ISIN"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_credit_1 (
 account_id             string           COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_agricultural_1 (
account_id             string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_other_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_freight_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_1 (
account_id                                string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                               string           COMMENT "Type of non-VM margin"
,additional_margin_or_other_type           string           COMMENT "Additional information on margin type"
,requirement_iso_currency                  string           COMMENT "Currency in which the margin is payable"
,requirement_amount                        decimal(38,2)    COMMENT "Required margin"
,cross_default_fund_offset                 boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
,unique_id                                 string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                    date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                      date             COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei string COMMENT "From reportingheader"
,reference string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_emissions_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fx_1 (
 account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_skininthegame_1 (
defaultfund                string           COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice            string          COMMENT "The CCP's unique internal identifier for the clearing service Where the default fund covers a single clearing service report the same internal identifier for the default funds"
,iso_currency               string          COMMENT "The 3-digit ISO currency code"
,sitg_amount                decimal(38,2)   COMMENT "Skin-in-the-game provided by CCP for a given service"
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader"
,reporting_period_end       date)           COMMENT "From reportingheader"
PARTITIONED BY (
ccp_lei                     string           COMMENT "From reportingheader"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_ccpmemberentities_1(
entity_fullname                              string    COMMENT "The full name of the legal entity"
,entity_lei                                   string    COMMENT "The LEI of the legal entity reported"
,ultimateparent_fullname                      string    COMMENT "The full name of the ultimate parent of the legal entity"
,ultimateparent_lei                           string    COMMENT "The LEI of the ultimate parent of the legal entity"
,clearingmember_flag                          boolean   COMMENT "TRUE if the entity LEI is a clearing member  services, FALSE otherwise"
,investment_agent_flag                        boolean   COMMENT "TRUE if the entity LEI is a investment agent service , FALSE otherwise"
,investment_counterparty_flag                 boolean   COMMENT "TRUE if the entity LEI is a investment counterparty services, FALSE otherwise"
,paymentbank_flag                             boolean   COMMENT "TRUE if the entity LEI is a payment bank services,, FALSE otherwise."
,custodian_flag                               boolean   COMMENT "TRUE if the entity LEI is a custodian services, FALSE otherwise"
,committed_secured_liquidityprovider_flag     boolean   COMMENT "TRUE if the CCP maintains a committed secured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_secured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a uncommitted secured liquidity arrangement with the entity ,FALSE otherwise"
,committed_unsecured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a committed unsecured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_unsecured_liquidityprovider_flag boolean   COMMENT "TRUE if the CCP maintains a uncommitted unsecured liquidity arrangement with the entity ,FALSE otherwise"
,committed_fxprovider_flag                    boolean   COMMENT "TRUE if the CCP maintains a committed FX arrangements  liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_fxprovider_flag                  boolean   COMMENT "TRUE if the CCP maintains a uncommitted FX arrangementsliquidity arrangement with the entity ,FALSE otherwise"
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_oil_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days              decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_freight_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_coal_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fixed_income_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "Type of Fixed Income instrument"
,curve_type             string          COMMENT "Interest rate curve type"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT  "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fx_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equity_derivative_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,market_capitalisation  string          COMMENT "Size of capitalisation"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_agricultural_1 (
 iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;
CREATE TABLE IF NOT EXISTS ti_cr_account_position_energy_coal_1 (
account_id              string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days              decimal(38,2)   COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference              string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equities_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_oil_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equity_derivative_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,market_capitalisation  string          COMMENT "Size of capitalisation"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_power_of_assessment_1(
clearing_member_lei                                       string
,default_fund                                              string
,clearing_service                                          string
,percentage_of_df_callable_per_one_member_default          int            COMMENT "Percentage of DF callable per default"
,poa_per_member_capped_at_member_loss_over_resources       boolean        COMMENT "PoA per member capped at member loss over resources "
,maximum_number_of_poa_calls_in_st_period                  int            COMMENT "Maximum number of calls in the observation period"
,unique_id                                                 string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                    date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                      date           COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                                  string         COMMENT "From reportingheader "
,reference                                                string         COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                  int            COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_cr_reportingheader_1(
ccp_lei                    string         COMMENT "LEI ID of CCP"
,ccp_name                   string         COMMENT "LEI Name  of CCP"
,reporting_period_start     date           COMMENT "Stress test period Start date"
,reporting_period_end       date           COMMENT "Stress test period End date"
,data_file_name             string         COMMENT "XML file name created in HUB"
,load_timestamp             timestamp      COMMENT "Execution time in HUB"
,unique_id                  string         COMMENT "Unique ID generated for each row in HUB"
,reference                  string         COMMENT "From BEEDS manifest file- for unique idenfication of submission"
,version                    int            COMMENT "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_emissions_1 (
account_id             string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Transaction Type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)    COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_metals_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)   COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1
(
liquidity_facilities_id				 string
,liquidity_provider_na_flag			 string
,liquidity_provider_lei				 string
,commitment_type					 string
,security_type						 string
,liquidity_term						 string
,first_usable_date					 date
,iso_currency_obtained				 string
,cash_iso_currency_provided			 string
,collateral_provided_iso_countrycodes string
,exclusive                           boolean
,liquidity_amount_gbp                decimal(38,2)
,unique_id                           string    comment "Unique ID generated for each row in HUB"
,reporting_period_start              date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                date      comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei         string comment "this is from reportingheader table"
,reference      string comment "From BEEDS manifest file - for unique identification of submission"
,version        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
ccp_lei                 string comment 'LEI ID of CCP',
ccp_name                string comment 'LEI Name  of CCP',
reporting_period_start date     comment 'Stress test period Start date',
reporting_period_end   date     comment 'Stress test period End date',
data_file_name         string    comment "XML file name created in HUB",
load_timestamp         timestamp comment "Execution time in HUB",
unique_id              string  comment "Unique ID generated for each row in HUB",
reference              string  comment "From BEEDS manifest file- for unique idenfication of submission",
version                int     comment "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_cashpaymentsreceipts_1(
   payment_receipt_date           date,
   account_id                     string,
   flow_type                      string,
   direction                      string,
   iso_currency                   string,
   associated_paymentbank_na_flag string,
   associated_paymentbank_lei     string,
   backup_paymentbank_na_flag     string,
   backup_paymentbank_lei         string,
   scenario_id                    int,
   payment_receipt_amount         decimal(38,2),
   unique_id                      string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start         date   COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end           date   COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
 PARTITIONED BY (
   ccp_lei   string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version   int    COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1(
   entity_full_name                             string,
   entity_lei                                   string,
   ultimateparent_full_name                     string,
   ultimateparent_lei                           string,
   clearingmember_flag                          boolean,
   investment_agent_flag                        boolean,
   investment_counterparty_flag                 boolean,
   paymentbank_flag                             boolean,
   custodian_flag                               boolean,
   committed_secured_liquidityprovider_flag     boolean,
   uncommitted_secured_liquidityprovider_flag   boolean,
   committed_unsecured_liquidityprovider_flag   boolean,
   uncommitted_unsecured_liquidityprovider_flag boolean,
   committed_fxprovider_flag                    boolean,
   uncommitted_fxprovider_flag                  boolean,
   unique_id                                    string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start                       date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end                         date COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
 PARTITIONED BY (
   ccp_lei   string COMMENT 'this is from reportingheader table',
   reference string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version   int    COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
  'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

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

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_physicalsettlements_1
(
settlement_date                     date
,account_id                         string
,isin                               string
,non_isin_identifier                string
,instrument_main_iso_currency       string
,cashleg_iso_currency               string
,direction_of_settlement_requirement string
,cash_amount                        decimal(38,2)
,market_value_of_noncashleg         decimal(38,2)
,scenario_id                        int
,value_of_noncashleg_under_scenario decimal(38,2)
,unique_id                          string   comment "Unique ID generated for each row in HUB"
,reporting_period_start             date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end               date     comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei      string comment "this is from reportingheader table"
,reference   string comment "From BEEDS manifest file - for unique identification of submission"
,version     int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique identification of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_operationalrequirements_1
(
payment_name            string
,requirement_category   string
,payment_date           date
,iso_currency           string
,currency_amount        decimal(38,2)
,unique_id              string    comment "Unique ID generated for each row in HUB"
,reporting_period_start date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end   date      comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei       string comment "this is from reportingheader table"
,reference    string comment "From BEEDS manifest file - for unique idenfication of submission"
,version      int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');

USE boe_{env}_ccpsst;
CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1(
   defaultfund                            string,
   clearingservice                        string,
   clearingmember_lei                     string,
   account_type                           string,
   otheraccount_type                      string,
   account_id                             string,
   initialmargin_iso_currency             string,
   scenario_id                            int,
   profit_and_loss_scenario_amount        decimal(38,2),
   profit_and_loss_date                   date,
   unique_id                              string COMMENT 'Unique ID generated for each row in HUB',
   reporting_period_start                 date COMMENT 'this is from reportingheader table - format YYYY-MM-DD',
   reporting_period_end                   date COMMENT 'this is from reportingheader table - format YYYY-MM-DD')
 PARTITIONED BY (
   ccp_lei                  string COMMENT 'this is from reportingheader table',
   reference                string COMMENT 'From BEEDS manifest file - for unique idenfication of submission',
   version                  int    COMMENT 'From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1')
 ROW FORMAT SERDE
   'org.apache.hadoop.hive.ql.io.orc.OrcSerde'
 STORED AS INPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat'
 OUTPUTFORMAT
   'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat'
 TBLPROPERTIES (
   'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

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
,unique_id                string comment "Unique ID generated for each row in HUB"
,reporting_period_start   date   comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end     date   comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei       string comment "this is from reportingheader table"
,reference    string comment "From BEEDS manifest file - for unique idenfication of submission"
,version      int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_otherinvestments_1
(
position_id                         int
,investment_type                    string
,investment_agent_lei               string
,investment_counterparty_lei        string
,investment_custodian_lei           string
,investment_isin                    string
,investment_maturity_date           date
,investment_iso_countrycode         string
,investment_cashvalue_iso_currency  string
,unstressed_value                   decimal(38,2)
,scenario_id                        int
,investment_stressed_scenario_value decimal(38,2)
,unique_id                          string   comment "Unique ID generated for each row in HUB"
,reporting_period_start             date     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end               date     comment "this is from reportingheader table - format YYYY-MM-DD"
)
partitioned  by
(
ccp_lei     string comment "this is from reportingheader table"
,reference  string comment "From BEEDS manifest file - for unique idenfication of submission"
,version    int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
USE boe_{env}_ccpsst;

CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei              string
,iso_currency                   string
,defaultfund                    string
,defaultfund_contribution_value decimal(38,2)
,unique_id                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start         date      comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end           date      comment "this is from reportingheader table - format YYYY-MM-DD"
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

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_agricultural_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_agricultural_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_agricultural_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;


INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_bonds_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_bonds_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_bonds_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_credit_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_credit_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_credit_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_emissions_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_emissions_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_emissions_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_coal_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_coal_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_energy_coal_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_oil_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_oil_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_energy_oil_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_other_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_energy_other_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_energy_other_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_equities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_equities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_equities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_equity_derivative_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_equity_derivative_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_equity_derivative_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_fixed_income_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_fixed_income_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_fixed_income_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_freight_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_freight_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_freight_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_fx_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_fx_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_fx_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_account_position_metals_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_account_position_metals_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_account_position_metals_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_ccpmemberentities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_ccpmemberentities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_ccpmemberentities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_clearingmembersaccounts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_clearingmembersaccounts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_clearingmembersaccounts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_collateralreceived_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_collateralreceived_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_collateralreceived_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_defaultfundcontribution_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_defaultfundcontribution_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_defaultfundcontribution_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_agricultural_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_agricultural_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_agricultural_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_bonds_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_bonds_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_bonds_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_credit_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_credit_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_credit_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_emissions_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_emissions_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_emissions_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_coal_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_coal_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_energy_coal_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_oil_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_oil_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_energy_oil_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_other_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_energy_other_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_energy_other_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_equities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equity_derivative_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_equity_derivative_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_equity_derivative_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fixed_income_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fixed_income_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_fixed_income_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_freight_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_freight_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_freight_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fx_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_fx_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_fx_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_metals_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_liquidation_costs_metals_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_liquidation_costs_metals_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_margin_requirements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_margin_requirements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_margin_requirements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_power_of_assessment_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_power_of_assessment_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_power_of_assessment_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_reportingheader_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_reportingheader_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_reportingheader_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_cr_skininthegame_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_cr_skininthegame_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_cr_skininthegame_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_cashpaymentsreceipts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_cashpaymentsreceipts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_cashpaymentsreceipts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_ccpmemberentities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_ccpmemberentities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_ccpmemberentities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_clearingmembersaccounts_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_clearingmembersaccounts_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_clearingmembersaccounts_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_collateralreceived_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_collateralreceived_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_collateralreceived_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_defaultfundcontribution_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_defaultfundcontribution_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_defaultfundcontribution_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_liquidityfacilities_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_liquidityfacilities_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_liquidityfacilities_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_operationalrequirements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_operationalrequirements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_operationalrequirements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_otherinvestments_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_otherinvestments_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_otherinvestments_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_physicalsettlements_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_physicalsettlements_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_physicalsettlements_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_reportingheader_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_reportingheader_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_reportingheader_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;

INSERT INTO ${hivevar:repl_db}.source_table
SELECT a.* FROM
(SELECT
'boe_{env}_ccpsst_consume.ti_lq_reverserepoinvestments_1' as table_name,
 'CCPSST' AS dataset,
   CASE WHEN '${hivevar:env_upper}'='LIV'
   THEN  array(named_struct('cluster_code','${hivevar:env_ana_cluster}', 'table_name', 'boe_{env}_ccpsst_consume.ti_lq_reverserepoinvestments_1'))
   ELSE  array(named_struct('cluster_code','${hivevar:env_upper}', 'table_name', 'boe_{env}_ccpsst_consume_repl.ti_lq_reverserepoinvestments_1'))
   END AS destinations,
 array(${hivevar:success_email}) AS notification_recipients,
 array(${hivevar:error_email}) AS error_notification_recipients
) AS a
LEFT OUTER JOIN ${hivevar:repl_db}.source_table b
 ON a.table_name = b.table_name
WHERE b.table_name IS NULL;