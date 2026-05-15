USE ${hiveconf:ccpsst_sz_db};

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