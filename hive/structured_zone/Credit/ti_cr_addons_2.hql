USE ${hiveconf:ccpsst_sz_db};

CREATE TABLE IF NOT EXISTS ti_cr_addons_2(
default_waterfall_code	string
clearing_member_code	string
product_category	string
initial_margin	double
concentration_add_on	double
reference_date	date
)
PARTITIONED BY (
ccp_lei                                     string    COMMENT "From reportingheader"
,reference                                   string    COMMENT "From BEEDS manifest file - for unique idenfication of submission"
,version                                     int       COMMENT "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1")
stored as orc
TBLPROPERTIES (
'orc.compress'='SNAPPY');