USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_account_position_credit_1 (
 account_id             string           COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,iso_currency           string          COMMENT "Currency in which the value and daily average are expressed"
,product_class          string          COMMENT "Product class of the instrument/contract"
,sub_asset_class        string          COMMENT "CDS Type - Index or Single Name"
,category               string          COMMENT "Index series or Single name category"
,underlying_name        string          COMMENT "Base underlying name - index series or single name"
,maturity_bucket        string          COMMENT "The maturity bucket of the instrument as per instructions"
,value_type             string          COMMENT "absolute position value or sensitivity"
,value                  decimal(38,2)   COMMENT "Value according to value type"
,daily_average          decimal(38,2)   COMMENT "Daily average value/sensitivity traded as per instructions"
,mpor_days               decimal(38,2)  COMMENT "Margin period of risk applicable"
,unique_id              string          COMMENT "Unique ID generated for each row in "
,reporting_period_start date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end   date            COMMENT "From reportingheader format YYYY-MM-DD"
,average_open_interest  decimal(38,2)
,market_depth_estimate     decimal(38,2))
PARTITIONED BY (
ccp_lei               string          COMMENT "From reportingheader "
,reference             string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version               int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");