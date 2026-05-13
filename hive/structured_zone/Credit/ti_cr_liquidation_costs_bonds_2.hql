USE ${hiveconf:ccpsst_sz_db};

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