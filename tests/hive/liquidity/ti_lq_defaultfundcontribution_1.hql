CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei              string
,iso_currency                   string
,defaultfund                    string
,defaultfund_contribution_value decimal(38,2)
,unique_id                      string
,reporting_period_start         date
,reporting_period_end           date
)
partitioned  by
(
ccp_lei      string
,reference   string
,version     int
)
stored as orc;