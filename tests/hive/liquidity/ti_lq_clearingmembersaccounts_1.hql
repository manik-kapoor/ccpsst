CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1(
   defaultfund                            string,
   clearingservice                        string,
   clearingmember_lei                     string,
   account_type                           string,
   otheraccount_type                      string,
   account_id                             string,
   initialmargin_iso_currency             string,
   scenario_id                            int,
   profit_and_loss_scenario_amount        decimal(38,2),
   profit_and_loss_date                   date,
   unique_id                              string,
   reporting_period_start                 date,
   reporting_period_end                   date)
 PARTITIONED BY (
   ccp_lei                  string,
   reference                string,
   version                  int)
stored as orc;