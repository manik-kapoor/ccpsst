USE ${hiveconf:ccpsst_sz_db};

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