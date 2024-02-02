CREATE TABLE IF NOT EXISTS ti_lq_operationalrequirements_1
(
payment_name            string
,requirement_category   string
,payment_date           date
,iso_currency           string
,currency_amount        decimal(38,2)
,unique_id              string
,reporting_period_start date
,reporting_period_end   date
)
partitioned  by
(
ccp_lei       string
,reference    string
,version      int
)
stored as orc;