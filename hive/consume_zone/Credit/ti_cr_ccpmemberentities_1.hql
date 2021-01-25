USE ${hiveconf:ccpsst_cz_db};

CREATE TABLE IF NOT EXISTS  ti_cr_ccpmemberentities_1(
 entity_fullname                              string    COMMENT "The full name of the legal entity"
,entity_lei                                   string    COMMENT "The LEI of the legal entity reported"
,edm_entity_fullname                          string    COMMENT "Entity full name from party table"
,ultimateparent_fullname                      string    COMMENT "The full name of the ultimate parent of the legal entity"
,ultimateparent_lei                           string    COMMENT "The LEI of the ultimate parent of the legal entity"
,edm_ultimateparent_fullname                  string    COMMENT "The full name of the ultimate parent from EDM Party table"
,edm_legal_jurisdiction                       string    COMMENT "Legal Juridication fron EDM Party table"
,ccp_cm_credit_rating                         string    COMMENT "From CCP Clearing Member table column credit quality "
,clearingmember_flag                          boolean   COMMENT "TRUE if the entity LEI is a clearing member  services, FALSE otherwise"
,investment_agent_flag                        boolean   COMMENT "TRUE if the entity LEI is a investment agent service , FALSE otherwise"
,investment_counterparty_flag                 boolean   COMMENT "TRUE if the entity LEI is a investment counterparty services, FALSE otherwise"
,paymentbank_flag                             boolean   COMMENT "TRUE if the entity LEI is a payment bank services,, FALSE otherwise."
,custodian_flag                               boolean   COMMENT "TRUE if the entity LEI is a custodian services, FALSE otherwise"
,committed_secured_liquidityprovider_flag     boolean   COMMENT "TRUE if the CCP maintains a committed secured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_secured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a uncommitted secured liquidity arrangement with the entity ,FALSE otherwise"
,committed_unsecured_liquidityprovider_flag   boolean   COMMENT "TRUE if the CCP maintains a committed unsecured liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_unsecured_liquidityprovider_flag boolean   COMMENT "TRUE if the CCP maintains a uncommitted unsecured liquidity arrangement with the entity ,FALSE otherwise"
,committed_fxprovider_flag                    boolean   COMMENT "TRUE if the CCP maintains a committed FX arrangements  liquidity arrangement with the entity ,FALSE otherwise"
,uncommitted_fxprovider_flag                  boolean   COMMENT "TRUE if the CCP maintains a uncommitted FX arrangementsliquidity arrangement with the entity ,FALSE otherwise"
,unique_id                                    string    COMMENT "Unique ID generated for each row in HUB"
,reporting_period_start                       date      COMMENT "From reportingheader format YYYY-MM-DD"
,reporting_period_end                         date      COMMENT "From reportingheader format YYYY-MM-DD"
,edm_ccp_name                                       string )
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY',
'orc.bloom.filter.columns'='edm_ccp_name',edm_ultimateparent_fullname);