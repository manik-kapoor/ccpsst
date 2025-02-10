CREATE DATABASE IF NOT EXISTS ${hivevar:consume_db_anl};

USE ${hiveconf:ccpsst_cz_db};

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
