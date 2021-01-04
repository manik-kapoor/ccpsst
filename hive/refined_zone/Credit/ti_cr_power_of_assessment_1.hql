USE ${hiveconf:ccpsst_rz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_power_of_assessment_1(
 clearing_member_lei                                       string
,edm_clearing_member_full_name                             string
,edm_clearing_member_ultipmate_parent_full_name            string
,default_fund                                              string
,clearing_service                                          string
,percentage_of_df_callable_per_one_member_default          int            COMMENT "Percentage of DF callable per default"
,poa_per_member_capped_at_member_loss_over_resources       boolean        COMMENT "PoA per member capped at member loss over resources "
,maximum_number_of_poa_calls_in_st_period                  int            COMMENT "Maximum number of calls in the observation period"
,unique_id                                                 string         COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                    date           COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                      date           COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
,edm_ccp_name
PARTITIONED BY (
ccp_lei                                                  string         COMMENT "From reportingheader "
,reference                                                string         COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                  int            COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
"orc.compress"="SNAPPY");