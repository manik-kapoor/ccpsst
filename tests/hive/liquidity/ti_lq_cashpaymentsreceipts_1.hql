CREATE TABLE IF NOT EXISTS ti_lq_cashpaymentsreceipts_1(
   payment_receipt_date           date,
   account_id                     string,
   flow_type                      string,
   direction                      string,
   iso_currency                   string,
   associated_paymentbank_na_flag string,
   associated_paymentbank_lei     string,
   backup_paymentbank_na_flag     string,
   backup_paymentbank_lei         string,
   scenario_id                    int,
   payment_receipt_amount         decimal(38,2),
   unique_id                      string,
   reporting_period_start         date,
   reporting_period_end           date)
 PARTITIONED BY (
   ccp_lei   string,
   reference string,
   version   int)
stored as orc;