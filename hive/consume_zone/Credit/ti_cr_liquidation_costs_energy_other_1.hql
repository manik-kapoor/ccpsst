USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_liquidation_costs_energy_other_1 (
iso_currency             string            COMMENT "Currency in which the value and daily average are expressed"
,product_class            string            COMMENT "Product class of the instrument/contract"
,transaction_type         string            COMMENT "Transaction Type"
,sub_product              string            COMMENT "sub-product/product name"
,delivery_type            string            COMMENT "Cash or physical delivery"
,maturity_bucket          string            COMMENT "The maturity bucket of the instrument as per instructions"
,value_type               string            COMMENT "absolute position value or sensitivity"
,liquidation_cost_0_25_da decimal(38,2)               COMMENT "Liquidation costs in bp for 25% of daily average"
,liquidation_cost_0_50_da decimal(38,2)               COMMENT "Liquidation costs in bp for 50% of daily average"
,liquidation_cost_1_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 100% of daily average"
,liquidation_cost_2_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 200% of daily average"
,liquidation_cost_5_00_da decimal(38,2)               COMMENT "Liquidation costs in bp for 500% of daily average"
,unique_id                string            COMMENT "Unique ID generated for each row in "
,reporting_period_start   date              COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end     date              COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name             string )
PARTITIONED BY (
ccp_lei                 string            COMMENT "From reportingheader "
,reference               string            COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                 int               COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name,transaction_type,sub_product');