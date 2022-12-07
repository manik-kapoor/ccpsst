USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1
(
entity_full_name                                  string
,entity_lei                                      string 
,edm_entity_full_name                          string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,ultimateparent_full_name                      string
,ultimateparent_lei                              string
,edm_ultimateparent_full_name                  string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'
,clearingmember_flag                          boolean  
,investment_agent_flag                          boolean  
,investment_counterparty_flag                  boolean  
,paymentbank_flag                              boolean  
,custodian_flag                                  boolean  
,committed_secured_liquidityprovider_flag      boolean  
,uncommitted_secured_liquidityprovider_flag      boolean  
,committed_unsecured_liquidityprovider_flag      boolean  
,uncommitted_unsecured_liquidityprovider_flag boolean  
,committed_fxprovider_flag                      boolean  
,uncommitted_fxprovider_flag                  boolean  
,unique_id                                      string    comment "Unique ID generated for each row in HUB"
,reporting_period_start                          date       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end                          date       comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string  comment 'LEI FULL Name from EDM'
)
partitioned  by
(
ccp_lei                            string comment "this is from reportingheader table"
,reference                        string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.bloom.filter.columns'='edm_ccp_name,file_name');
