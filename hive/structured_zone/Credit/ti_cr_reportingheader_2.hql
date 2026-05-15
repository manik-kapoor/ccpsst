USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE  ti_cr_reportingheader_2(
ccp_lei                    string         COMMENT "LEI ID of CCP"
,ccp_name                   string         COMMENT "LEI Name  of CCP"
,reporting_period_start     date           COMMENT "Stress test period Start date"
,reporting_period_end       date           COMMENT "Stress test period End date"
,data_file_name             string         COMMENT "XML file name created in HUB"
,load_timestamp             timestamp      COMMENT "Execution time in HUB"
,unique_id                  string         COMMENT "Unique ID generated for each row in HUB"
,reference                  string         COMMENT "From BEEDS manifest file- for unique idenfication of submission"
,version                    int            COMMENT "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1"
)
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');