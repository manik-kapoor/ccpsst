USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_clearingmembersaccounts_2(
default_waterfall_code                                          string          COMMENT "The CCP's unique internal identifier for the default fund"
,clearing_service                                               string          COMMENT "The CCPs unique internal identifier for the clearing service. Where the default fund covers a single clearing service, report the same internal identifier for the default funds"
,clearing_member_code                                           string          COMMENT "The LEI of the clearing member"
,account_group_code                                             string          COMMENT "The type of clearing account"
,account_id                                                     string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,client_id                                                      string          COMMENT "The LEI of client" 
,account_description                                            string          COMMENT "Unique identifier for each account, of each clearing member, in each clearing service"
,other_account_type                                             string          COMMENT "Additional information on account type"
,use_surplus_same_cm_same_df                                    string          COMMENT "The initial margin currency of the account"
,sequence_for_coverage_of_losses                                string          COMMENT "Stress test scenario id, this is to allow for multiple scenarios"
,surplus_can_be_used_in_other_dfs_for_the_same_cm               boolean         COMMENT "The stress profit or loss on the account resulting from Scenario 1"
,porting                                                        boolean         COMMENT "The date on which the P/L is realised"
,reference_date                                                 date            
,unique_id                                                      string          COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                                         date            COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                                           date            COMMENT "From reportingheader format YYYY-MM-DD")
PARTITIONED BY (
ccp_lei                                                       string          COMMENT "From reportingheader"
,reference                                                     string          COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                                       int             COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');