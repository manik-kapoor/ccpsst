USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE  ti_cr_reportingheader_1(
ccp_lei                    string         COMMENT "LEI ID of CCP"
,ccp_name                   string         COMMENT "LEI Name  of CCP"
,reporting_period_start     date           COMMENT "Stress test period Start date"
,reporting_period_end       date           COMMENT "Stress test period End date"
,data_file_name             string         COMMENT "XML file name created in HUB"
,loadtime_timestamp         timestamp      COMMENT "Execution time in HUB"
,unique_id                  string         COMMENT "Unique ID generated for each row in HUB"
,reference                  string         COMMENT "From BEEDS manifest file- for unique idenfication of submission"
,version                    int            COMMENT "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE  ti_cr_ccpmemberentities_1(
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

CREATE TABLE  ti_cr_clearingmembersaccounts_1(
defaultfund                                                    string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearingservice                                                string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearingmember_lei                                             string          COMMENT "The LEI of the clearing member"
,account_type                                                   string          COMMENT "The type of clearing account"
,otheraccount_type                                              string          COMMENT "Additional information on account type"
,account_id                                                     string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,initialmargin_iso_currency                                     string          COMMENT "The initial margin currency of the account"
,scenario_id                                                    int             COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,profit_and_loss_scenario_amount                                decimal(38,12)  COMMENT "The stress profit or loss on the account resulting from Scenario 1"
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

CREATE TABLE  boe_dev_ccpsst_structured.ti_cr_collateralreceived_1(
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
,uniqueid                               string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                 date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                   date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                               string          COMMENT "From reportingheader "
,reference                             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE  ti_cr_reverserepoinvestments_1(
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

CREATE TABLE  ti_cr_skininthegame_1 (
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

CREATE TABLE  ti_cr_margin_requirements_1 (
account_id                                string           COMMENT "The CCP should provide a unique identifier for each account,of each clearing member,in each clearing service"
,margin_type                               string           COMMENT "Type of non-VM margin"
,additional_margin_or_Other_Type           string           COMMENT "Additional information on margin type"
,requirement_iso_currency                  string           COMMENT "Currency in which the margin is payable"
,requirement_amount                        decimal(38,2)    COMMENT "Required margin"
,cross_default_fund_Offset                 boolean          COMMENT "Boolean indicating whether cross-DF offset is applicable"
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

CREATE TABLE  ti_cr_power_of_assessment_1(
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

CREATE TABLE  ti_cr_account_position_fixed_income_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "Type of Fixed Income instrument"
,curve_type             string          COMMENT "Interest rate curve type"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_energy_coal_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               int             COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_energy_oil_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays             int             COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_energy_other_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_metals_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays              decimal(38,2)    COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_equities_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin                   string          COMMENT "ISIN"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_bonds_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin                   string          COMMENT "ISIN"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_fx_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_equity_derivative_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_agricultural_1 (
account_id             string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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


CREATE TABLE  ti_cr_account_position_emissions_1 (
account_id             string         COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)    COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_freight_1 (
account_id             string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivary_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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

CREATE TABLE  ti_cr_account_position_credit_1 (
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
,mpordays               decimal(38,2)   COMMENT "Margin period of risk applicable"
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


CREATE TABLE  ti_cr_liquidation_costs_fixed_income_1 (
iso_currency             string          COMMENT "Currency in which the value and daily average are expressed"
,product_class            string          COMMENT "Product class of the instrument/contract"
,sub_asset_class          string          COMMENT "CDS Type - Index or Single Name"
,curve_type               string          COMMENT "Interest rate curve type"
,maturity_bucket          string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int             COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int             COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int             COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int             COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int             COMMENT "Liquidation costs in bp for 500% of daily average"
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


CREATE TABLE  ti_cr_liquidation_costs_energy_coal_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Energy transaction type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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


CREATE TABLE  ti_cr_liquidation_costs_energy_oil_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Energy transaction type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_energy_other_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Energy transaction type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_metals_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Energy transaction type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_equities_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_bonds_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,sub_product              string            COMMENT "sub-product/product name"
,isin                     string            COMMENT "ISIN"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int               COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_fx_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,delivery               string          COMMENT "FX delivery"
,sub_product            string          COMMENT "sub-product/product name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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


CREATE TABLE  ti_cr_liquidation_costs_equity_derivative_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_product            string          COMMENT "sub-product/product name"
,isin_or_index          string          COMMENT "ISIN or index"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_agricultural_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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


CREATE TABLE  ti_cr_liquidation_costs_emmisions_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_freight_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,transaction_type       string          COMMENT "Energy transaction type"
,sub_product            string          COMMENT "sub-product/product name"
,delivery_type          string          COMMENT "Cash or physical delivery"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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

CREATE TABLE  ti_cr_liquidation_costs_credit_1 (
iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da int   COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da int   COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da int   COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da int   COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da int   COMMENT "Liquidation costs in bp for 500% of daily average"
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