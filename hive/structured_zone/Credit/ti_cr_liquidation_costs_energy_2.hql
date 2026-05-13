USE ${hiveconf:ccpsst_sz_db};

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