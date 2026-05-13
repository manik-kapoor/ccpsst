USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_cr_account_pnl_2 ( 
default_waterfall_code                       string
,clearing_member_code                        string
,account_id                                  string
,scenario_id                                 string
,iso_currency                                string
,total_scenario_pnl                          double
,non_stress_pnl                              double
,required_margin_collateral_stressed         double
,total_margin_collateral_stressed            double
,stress_pnl_after_stressed_required_margin   double
,stress_pnl_after_stressed_total_margin      double
,reference_date                              date
,unique_id                                   string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                      date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                        date      COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
hccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');
