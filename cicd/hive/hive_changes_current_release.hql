USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE  ti_cr_reportingheader_2(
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


CREATE TABLE IF NOT EXISTS  ti_cr_ccpmemberentities_2(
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


CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_2(
default_waterfall_code                                          string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearing_service                                               string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearing_member_code                                           string          COMMENT "The LEI of the clearing member"
,account_group_code                                             string          COMMENT "The type of clearing account"
,account_id                                                     string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,client_id                                                      string          COMMENT "The LEI of client" 
,account_description                                            string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,other_account_type                                             string          COMMENT "Additional information on account type"
,use_surplus_same_cm_same_df                                    string          COMMENT "The initial margin currency of the account"
,sequence_for_coverage_of_losses                                string          COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,surplus_can_be_used_in_other_dfs_for_the_same_cm               boolean         COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,porting                                                        boolean         COMMENT "The date on which the P/L is realised"
,reference_date                                                 date            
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


CREATE TABLE IF NOT EXISTS ti_cr_clearingmemberfinancialresources_2(
entity_code                                   string    COMMENT "The code of the legal entity"
,iso_currency                                 string    COMMENT "The currency code"
,as_of_date                                   date
,actual_value                                 double
,required_amount                              double
,type                                         string
,source                                       string
,note                                         string
,reference_date                               date
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
hccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');


CREATE TABLE IF NOT EXISTS  ti_cr_prefundedresource_2(
default_waterfall_code                        string
,default_waterfall_layer                      string
,available_at_level                           string
,scenario_id                                  string
,iso_currency                                 string
,amount                                       double
,description                                  string
,reference_date                               date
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


CREATE TABLE IF NOT EXISTS ti_cr_defaultfundcontribution_2
(
default_waterfall_code          string
,clearing_member_code           string
,iso_currency                   string
,scenario_id                    string
,defaultfund_contribution_value double
,reference_date                 date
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


CREATE TABLE IF NOT EXISTS  ti_cr_power_of_assessment_2(
default_waterfall_code                                     string
,clearing_member_code                                      string
,poa_for_nth_default_non_cumulative                        string
,iso_currency                                              int
,poa_amount_callable                                       boolean
,capped_at_stress_loss_over_member_resources               int
,reference_date                                            date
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


CREATE TABLE IF NOT EXISTS  ti_cr_margin_requirements_2 (
default_waterfall_code                    string
,clearing_member_code                      string
,account_id                                string
,margin_type                               string
,margin_type_detail                        string
,requirement_iso_currency                  string
,requirement_amount                        double
,reference_date                            date
,unique_id                                 string           COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                    date             COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                      date             COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                    string COMMENT "From reportingheader"
,reference                                 string COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                   int COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");


CREATE TABLE IF NOT EXISTS ti_cr_account_pnl_2 ( 
default_waterfall_code                       string
,clearing_member_code                        string
,account_id                                  string
,scenario_id                                 string
,iso_currency                                string
,total_scenario_pnl                          double
,non_stress_pnl                              double
,required_margin_collateral_stressed         double
,total_margin_collateral_stressed            double
,stress_pnl_after_stressed_required_margin   double
,stress_pnl_after_stressed_total_margin      double
,reference_date                              date
,unique_id                                   string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                      date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                        date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
hccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');


CREATE TABLE IF NOT EXISTS ti_cr_account_position_energy_2 (
default_waterfall_code     string
,clearing_member_code       string
,account_id                 string
,product_category           string
,product_class              string
,sub_product                string
,contract_iso_currency      string
,underlying_iso_currency    string
,transaction_type           string
,delivery_type              string
,delivery_point_eic_code    string
,delivery_point_country_code string
,delivery_point_name        string
,maturity_bucket            string
,risk_factor_code           string
,sensitivity_type           string
,sensitivity_value          double
,position_gamma             double
,position_vega              double
,position_rho               double
,daily_average              double
,average_open_interest      double
,market_depth_estimate_1    double
,market_depth_estimate_2    double
,mpor_days                  integer
,reference_date             date
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD"
,reporting_period_end       date            COMMENT "this is from reportingheader IF NOT EXISTS - format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                     string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');


CREATE TABLE IF NOT EXISTS  ti_cr_account_position_agricultural_2 (
default_waterfall_code    string
,clearing_member_code      string
,account_id                string
,product_category          string
,product_class             string
,sub_product               string
,iso_currency              string
,transaction_type          string
,delivery_type             string
,maturity_bucket           string
,risk_factor_code          string
,sensitivity_type          string
,sensitivity_value         double
,position_gamma            double
,position_vega             double
,position_rho              double
,daily_average             double
,average_open_interest     double
,market_depth_estimate_1   double
,market_depth_estimate_2   double
,mpor_days                 integer
,reference_date            date
,unique_id                 string          COMMENT "Unique ID generated for each row in "
,reporting_period_start    date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end      date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                    string          COMMENT "From reportingheader "
,reference                 string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                   int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");


CREATE TABLE IF NOT EXISTS ti_cr_account_position_metals_2 (
default_waterfall_code     string
,clearing_member_code       string
,account_id                 string
,product_category           string
,product_class              string
,sub_product                string
,contract_iso_currency      string
,underlying_iso_currency    string
,transaction_type           string
,delivery_type              string
,maturity_bucket            string
,risk_factor_code           string
,sensitivity_type           string
,sensitivity_value          double
,position_gamma             double
,position_vega              double
,position_rho               double
,daily_average              double
,average_open_interest      double
,market_depth_estimate_1    double
,market_depth_estimate_2    double
,mpor_days                  integer
,reference_date             date
,unique_id                  string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start     date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end       date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                     string          COMMENT "From reportingheader "
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc 
TBLPROPERTIES (
"orc.compress"="SNAPPY");


CREATE TABLE IF NOT EXISTS ti_cr_account_position_freight_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,product_class            string
,sub_product            string
,contract_iso_currency            string
,underlying_iso_currency            string
,size            string
,route_time            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,position_rho            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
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

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equities_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,market_capitalisation            string
,iso_currency            string
,isin            string
,aggregated_others            string
,lei_of_issuer_if_cm            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_equity_derivative_2 (
zdefault_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,market_capitalisation            string
,iso_currency            string
,isin            string
,index            string
,lei_of_issuer_if_cm            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,position_rho            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_bonds_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,iso_currency            string
,isin            string
,lei_of_issuer_if_cm            string
,maturity_date            date
,maturity_bucket            string
,modified_duration            double
,rating_bracket            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_bonds_derivatives_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,iso_currency            string
,underlying_type            string
,underlying_modified_duration            double
,underlying_id            string
,lei_of_issuer_if_cm            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_fx_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,base_iso_currency            string
,quote_iso_currency            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code_base_currency            string
,risk_factor_code_quote_currency            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_positions_interest_rate_inflation_2(
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,curve_type            string
,iso_currency            string
,maturity            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_credit_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,rating_bracket            string
,iso_currency            string
,maturity_bucket            string
,underlying            string
,underlying_name            string
,lei_of_issuer_if_cm            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS ti_cr_account_position_environmental_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,product_class            string
,sub_product            string
,iso_currency            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,position_rho            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei                     string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_2 (
product_category            string
,product_class            string
,sub_product            string
,contract_iso_currency            string
,underlying_iso_currency            string
,transaction_type            string
,delivery_type            string
,delivery_point_eic_code            string
,delivery_point_country_code            string
,delivery_point_name            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_agricultural_2 (
product_category            string
,product_class            string
,sub_product            string
,iso_currency            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_metals_2 (
product_category            string
,product_class            string
,sub_product            string
,contract_iso_currency            string
,underlying_iso_currency            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_other_commodities_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,sub_product            string
,iso_currency            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,sensitivity_value            double
,position_gamma            double
,position_vega            double
,position_rho            double
,daily_average            double
,average_open_interest            double
,market_depth_estimate_1            double
,market_depth_estimate_2            double
,mpor_days            integer
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

 CREATE TABLE IF NOT EXISTS  ti_cr_account_position_energy_spot_2 (
default_waterfall_code            string
,clearing_member_code            string
,account_id            string
,product_category            string
,product_class            string
,sub_product            string
,contract_iso_currency            string
,underlying_iso_currency            string
,delivery_point_eic_code            string
,delivery_point_country_code            string
,delivery_point_name            string
,risk_factor_code            string
,value_of_payment_obligation            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY"); 

CREATE TABLE IF NOT EXISTS ti_cr_excluded_positions_2(
default_waterfall_code            string
,product_category            string
,product_type            string
,comments            string
,reference_date            date
)
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS ti_cr_vega_sensitivities_2(
default_waterfall_code            string
,product_category            string
,product_class            string
,size_median_vega_position            double
,size_cost_in_volume_points            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS ti_cr_addons_2(
default_waterfall_code	string
clearing_member_code	string
product_category	string
initial_margin	double
concentration_add_on	double
reference_date	date
)
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_freight_2 (
product_category            string
,product_class            string
,sub_product            string
,contract_iso_currency            string
,underlying_iso_currency            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equities_2 (
product_category            string
,market_capitalisation            string
,iso_currency            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_equity_derivative_2 (
product_category            string
,market_capitalisation            string
,iso_currency            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_bonds_2 (
product_category            string
,sub_product            string
,iso_currency            string
,maturity_date            date
,maturity_bucket            string
,maturity_range            string
,rating_bracket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_bonds_derivatives_2 (
product_category            string
,sub_product            string
,iso_currency            string
,underlying_type            string
,underlying_id            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_fx_2 (
product_category            string
,sub_product            string
,base_iso_currency            string
,quote_iso_currency            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code_base_currency            string
,risk_factor_code_quote_currency            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_interest_rate_inflation_2 (
product_category            string
,sub_product            string
,curve_type            string
,iso_currency            string
,maturity            string
,risk_factor_code            string
,sensitivity_type            string
,reference_sensitivity            double
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_credit_2 (
product_category            string
,sub_product            string
,rating_bracket            string
,iso_currency            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");

CREATE TABLE IF NOT EXISTS ti_cr_liquidation_costs_environmental_2 (
product_category            string
,product_class            string
,sub_product            string
,iso_currency            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei                     string          COMMENT "this is from reportingheader IF NOT EXISTS"
,reference                  string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                    int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_other_commodities_2 (
product_category            string
,sub_product            string
,iso_currency            string
,transaction_type            string
,delivery_type            string
,maturity_bucket            string
,risk_factor_code            string
,sensitivity_type            string
,liquidation_costs_percent_daily_average            double
,liquidation_costs_value            double
,reference_date            date
)
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");