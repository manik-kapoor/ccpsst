USE ${hiveconf:ccpsst_rz_db};

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
ccp_lei	                string         comment 'LEI ID of CCP',
ccp_name	        	string         comment 'LEI Name  of CCP',
edm_ccp_name            string         comment 'LEI FUll Name from EDM - MOSR DB Party table in HUB',	
reporting_period_start	date           comment 'Stress test period Start date',
reporting_period_end	date           comment 'Stress test period End date',
file_name	        	string         comment "XML file name created in HUB",
load_timestamp	        timestamp      comment "Execution time in HUB",
unique_id	        	string         comment "Unique ID generated for each row in HUB",
reference	        	string         comment "From BEEDS manifest file- for unique idenfication of submission",
version	                int            comment "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1",
ingestion_id			string		   comment "The workflow ingestion_id ID generated for each ingestion"
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
