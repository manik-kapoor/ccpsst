CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1(
   entity_full_name                             string,
   entity_lei                                   string,
   ultimateparent_full_name                     string,
   ultimateparent_lei                           string,
   clearingmember_flag                          boolean,
   investment_agent_flag                        boolean,
   investment_counterparty_flag                 boolean,
   paymentbank_flag                             boolean,
   custodian_flag                               boolean,
   committed_secured_liquidityprovider_flag     boolean,
   uncommitted_secured_liquidityprovider_flag   boolean,
   committed_unsecured_liquidityprovider_flag   boolean,
   uncommitted_unsecured_liquidityprovider_flag boolean,
   committed_fxprovider_flag                    boolean,
   uncommitted_fxprovider_flag                  boolean,
   unique_id                                    string,
   reporting_period_start                       date,
   reporting_period_end                         date)
 PARTITIONED BY (
   ccp_lei   string,
   reference string,
   version   int)
stored as orc;