USE ${hiveconf:ccpsst_sz_db};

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