CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1
(
liquidity_facilities_id				 string
,liquidity_provider_na_flag			 string
,liquidity_provider_lei				 string
,commitment_type					 string
,security_type						 string
,liquidity_term						 string
,first_usable_date					 date
,iso_currency_obtained				 string
,cash_iso_currency_provided			 string
,collateral_provided_iso_countrycodes string
,exclusive                           boolean
,liquidity_amount_gbp                decimal(38,2)
,unique_id                           string
,reporting_period_start              date
,reporting_period_end                date
)
partitioned  by
(
ccp_lei         string
,reference      string
,version        int
)
stored as orc;