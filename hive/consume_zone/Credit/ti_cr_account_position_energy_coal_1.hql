USE ${hiveconf:ccpsst_cz_db};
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
,average_open_interest  decimal(38,2)
,market_depth_estimate     decimal(38,2)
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