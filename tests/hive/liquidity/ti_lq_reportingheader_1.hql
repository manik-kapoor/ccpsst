CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
ccp_lei                 string
ccp_name                string
reporting_period_start date
reporting_period_end   date
data_file_name         string
load_timestamp         timestamp
unique_id              string
reference              string
version                int
)
stored as orc
TBLPROPERTIES (
    'orc.compress'='SNAPPY');
