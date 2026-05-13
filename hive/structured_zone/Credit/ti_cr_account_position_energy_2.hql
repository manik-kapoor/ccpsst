USE ${hiveconf:ccpsst_sz_db};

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