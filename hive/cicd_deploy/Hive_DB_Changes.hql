USE boe_sys_ccpsst_refined;

CREATE TABLE IF NOT EXISTS ti_lq_cashpaymentsreceipts_1
(
defaultfund                                              string         comment "From Table B"
,clearingservice                                         string         comment "From Table B"
,clearingmember_lei                                      string         comment "From Table B"
,edm_clearingmember_full_name                             string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name              string         comment "From Table B"
,account_type                                            string         comment "From Table B"
,otheraccount_type                                       string         comment "From Table B"
,payment_receipt_date			                         date
,account_id						                         string
,flow_type						                         string
,direction						                         string
,iso_currency					                         string
,iso_currency_exists_edm                                 boolean       comment "Check on EDM Currency True if Currecnt exists False if not"
,associated_paymentbank_na_flag	                         String
,associated_paymentbank_lei		                         string
,edm_associated_paymentbank_full_name                    string
,edm_associated_paymentbank_ultimate_parent_full_name   string
,backup_paymentbank_na_flag		                        string
,backup_paymentbank_lei			                        string
,edm_backup_paymentbank_ful_name                        string
,edm_backup_paymentbank_ultimate_parent_full_name       string
,scenario_id					                        int
,payment_receipt_amount			                        decimal(38,2)
,edm_fx_mid_rate_exists		                            boolean		comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate				                            decimal(38,12)
,payment_receipt_amount_gbp                              decimal(38,2)
,file_name						                        string    comment "XML file name created in HUB"
,load_time						                        timestamp comment "Execution time in HUB"
,unique_id						                        string    comment "Unique ID generated for each row in HUB"
,reporting_period_start			                        			  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end			                        date 	  comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                           string
)                                                       
partitioned  by                                         
(                                                       
ccp_lei							                        string comment "this is from reportingheader table"
,reference						                        string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");
	
CREATE TABLE IF NOT EXISTS ti_lq_ccpmemberentities_1
(
entity_fullname								  string   
,entity_lei									  string 
,edm_entity_fullname                          string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'  
,ultimateparent_fullname					  string   
,ultimateparent_lei							  string
,edm_ultimateparent_fullname                  string  comment 'LEI Full_name from EDM - MOSR DB Party table in HUB'   
,clearingmember_flag						  boolean  
,investment_agent_flag						  boolean  
,investment_counterparty_flag				  boolean  
,paymentbank_flag							  boolean  
,custodian_flag								  boolean  
,committed_secured_liquidityprovider_flag	  boolean  
,uncommitted_secured_liquidityprovider_flag	  boolean  
,committed_unsecured_liquidityprovider_flag	  boolean  
,uncommitted_unsecured_liquidityprovider_flag boolean  
,committed_fxprovider_flag					  boolean  
,uncommitted_fxprovider_flag	              boolean  
,file_name									  string    comment "XML file name created in HUB"
,load_time									  timestamp comment "Execution time in HUB"
,unique_id									  string    comment "Unique ID generated for each row in HUB"
,reporting_period_start						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,edm_ccp_name                                 string  comment 'LEI FULL Name from EDM'
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_clearingmembersaccounts_1
(
 defaultfund						              string
,clearingservice					          string
,clearingmember_lei					          string
,edm_clearingmember_full_name                  string           comment 'EDM Party table Full Name'
,edm_clearingmember_ultimateparent_full_name   string           comment 'EDM Party table Full Name'
,account_type						          string           
,otheraccount_type					          string           
,account_id							          string           
,initialmargin_iso_currency			          string           
,initialmargin_iso_currency_exists_edm		  boolean          comment 'Check in EDM Currency table True if currecny exists False if not'
,scenario_id						          int
,profit_and_loss_scenario_amount	          decimal(38,12)
,edm_fx_mid_rate_exists                       boolean          comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                              decimal(38,12)   comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,profit_and_loss_scenario_amount_gbp          decimal(38,2)    comment 'if currecny exists in EDM fxrate then profit_and_loss_scenario_amount * edm_fx_mid_rate'
,profit_and_loss_date				          date
,file_name							          string           comment 'XML file name created in HUB'
,load_time							          timestamp        comment 'Execution time in HUB'
,unique_id							          string           comment 'Unique ID generated for each row in HUB'
,reporting_period_start				          date 	           comment 'this is from reportingheader table - format YYYY-MM-DD'
,reporting_period_end				          date 	           comment 'this is from reportingheader table - format YYYY-MM-DD'
,edm_ccp_name                                 string           comment 'from header table'
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_collateralreceived_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,account_id						                   string
,collateral_type				                   string
,collateral_type_other			                   string
,collateral_isin				                   string
,collateral_country_iso_code	                   string
,collateral_country_iso_code_exists_edm            boolean        comment "Check in EDM Country table True if countrycode exists False if not"
,collateral_maturity_date		                   date
,collateral_custodian_lei		                   string
,edm_collateral_custodian_fullname                 string         comment "from EDM Party Fullname get the data from Table A"
,edm_collateral_custodian_ultimateparent_fullname  string          comment "from EDM Party Fullname get the data from Table A"
,collateral_iso_currency		                   string
,collateral_iso_currency_exists_edm                string         comment "Check on EDM Currency True if Currecnt exists False if not"
,collateral_market_value		                   decimal(38,2)  
,collateral_cover_value			                   decimal(38,2)
,edm_fx_mid_rate_exists                            boolean         comment 'check in EDM fx_rates if currecy exists - True if exixts else False'
,edm_fx_mid_rate                                   decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,collateral_market_value_gbp                       decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_market_value * edm_fx_mid_rate else NULL'
,collateral_cover_value_gbp                        decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_cover_value * edm_fx_mid_rate else NULL'
,collateral_permitted_usage		                   string
,collateral_first_usable_date	                   date
,scenario_id					                   int
,collateral_stressed_scenario_value	               decimal(38,2)
,collateral_stressed_scenario_value_gbp            decimal(38,2)  comment 'if currecny exists in EDM fxrate then collateral_stressed_scenario_value * edm_fx_mid_rate else NULL'
,file_name									       string          comment "XML file name created in HUB"
,load_time									       timestamp       comment "Execution time in HUB"
,unique_id									       string          comment "Unique ID generated for each row in HUB"
,reporting_period_start						       date 	       comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end						       date 	       comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                      string          comment 'from header table'
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_defaultfundcontribution_1
(
clearingmember_lei				              string
,edm_clearingmember_full_name                  string
,edm_clearingmember_ultimateparent_full_name   string
,iso_currency					              string
,iso_currency_exists_edm                       boolean
,defaultfund					              string
,defaultfund_contribution_value	              decimal(38,2)
,edm_fx_mid_rate_exists					      boolean		comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate				              decimal(38,12)
,defaultfund_contribution_value_gbp		      decimal(38,2)
,file_name						              string    comment "XML file name created in HUB"
,load_time						              timestamp comment "Execution time in HUB"
,unique_id						              string    comment "Unique ID generated for each row in HUB"
,reporting_period_start			              			  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end			              date 	  comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                 string
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_liquidityfacilities_1
(
liquidity_facilities_id				             string
,liquidity_provider_na_flag			             string
,liquidity_provider_lei				             string
,liquidity_provider_full_name                    string
,liquidity_provider_ultimate_parent_full_name    string
,commitment_type					             string
,security_type						             string
,liquidity_term						             string
,first_usable_date					             date
,iso_currency_obtained				             string
,iso_currency_obtained_exists_edm		         boolean
,cash_iso_currency_provided			             string
,cash_iso_currency_provided_exists_edm	         string
,collateral_provided_iso_countrycode             string
,collateral_provided_iso_countrycode_exits_edm  string
,exclusive							             boolean
,liquidity_amount_gbp					         decimal(38,2)
,file_name						                 string    comment "XML file name created in HUB"
,load_time						                 timestamp comment "Execution time in HUB"
,unique_id						                 string    comment "Unique ID generated for each row in HUB"
,reporting_period_start				  	          	  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end			                 date 	   comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                    string
)
partitioned  by
(
ccp_lei							string comment "this is from reportingheader table"
,reference						string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                        int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");


CREATE TABLE IF NOT EXISTS ti_lq_operationalrequirements_1
(
payment_name			string
,requirement_category	string
,payment_date			date
,iso_currency			string
,iso_currency_exists_edm boolean
,currency_amount		decimal(38,2)
,edm_fx_mid_rate		decimal(38,12)
,edm_fx_mid_rate_exists	boolean		comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,file_name				string    comment "XML file name created in HUB"
,currency_amount_gbp	decimal(38,2),load_time				timestamp comment "Execution time in HUB"
,unique_id				string    comment "Unique ID generated for each row in HUB"
,reporting_period_start						  date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end	date 	   comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name           string
)
partitioned  by
(
ccp_lei					string comment "this is from reportingheader table"
,reference				string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_otherinvestments_1
(
 position_id						                    int
,investment_type					                    string
,investment_agent_lei				                    string
,edm_investment_agent_ful_name                          string
,edm_investment_agent_ultimate_parent_full_name         string
,investment_counterparty_lei		                    string
,investment_custodian_lei			                    string
,edm_investment_counterparty_full_name                  string
,edm_investment_counterparty_ultimate_parent_full_name  string
,investment_isin					                    string
,investment_maturity_date			                    date
,investment_iso_countrycode			                    string
,edm_investment_iso_countrycode_exists_edm              boolean         comment 'True if CountryCode exixts in EDM Country Else False'
,investment_cashvalue_iso_currency	                    string
,investment_cashvalue_iso_currency_exists_edm           boolean         comment 'True if iso exixts in EDM Currency Else False'
,unstressed_value					                    decimal(38,2)
,edm_fx_mid_rate_exists					                boolean		    comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate				                        decimal(38,12)  comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,unstressed_value_gbp                                   decimal(38,2)   comment 'if currecny exists in EDM fxrate then unstressed_value * edm_fx_mid_rate'
,scenario_id						                    int
,investment_stressed_scenario_value	                    decimal(38,2)
,investment_stressed_scenario_value_gbp                 decimal(38,2)   comment 'if currecny exists in EDM fxrate then investment_stressed_scenario_value * edm_fx_mid_rate'
,file_name							                    string    comment "XML file name created in HUB"
,load_time							                    timestamp comment "Execution time in HUB"
,unique_id							                    string    comment "Unique ID generated for each row in HUB"
,reporting_period_start				                    date 	  comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end				                    date 	  comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                           string
)
partitioned  by
(
ccp_lei					string comment "this is from reportingheader table"
,reference				string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_physicalsettlements_1
(
defaultfund                                        string         comment "From Table B"
,clearingservice                                   string         comment "From Table B"
,clearingmember_lei                                string         comment "From Table B"
,edm_clearingmember_full_name                       string         comment "From Table B"
,edm_clearingmember_ultimateparent_full_name        string         comment "From Table B"
,account_type                                      string         comment "From Table B"
,otheraccount_type                                 string         comment "From Table B"
,settlement_date				                   date
,account_id							               string
,isin								               string
,non_isin_identifier				               string
,instrument_main_iso_currency				       string
,instrument_main_iso_currency_edm		           boolean        comment "Check on EDM Currency True if Currecnt exists False if not"
,cashleg_iso_currency				               string
,cashleg_iso_currency_exists_edm		           boolean
,direction_of_settlement_requirement	           string
,cash_amount						               decimal(38,2)
,edm_fx_mid_rate_cashleg_exists		               boolean		  comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_cashleg				           decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,cash_amount_gbp                                   decimal(38,2)  comment 'if currecny exists in EDM fxrate then cash_amount * edm_fx_mid_rate_cashleg else NULL'
,market_value_of_noncashleg			               decimal(38,2)
,edm_fx_mid_rate_isin_main_exists		           boolean		  comment "TRUE if edm_fx_mid_rate got a value, FALSE otherwise"
,edm_fx_mid_rate_isin_main				           decimal(38,12) comment 'If currcny exists in EDM fxrate get the mid_rate else NULL'
,market_value_of_noncashleg_gbp                    decimal(38,2)  comment 'if currecny exists in EDM fxrate then market_value_of_noncashleg * edm_fx_mid_rate_isin_main else NULL'
,scenario_id						               int
,value_of_noncashleg_under_scenario	               decimal(38,2)
,value_of_noncashleg_under_scenario_gbp            decimal(38,2)  comment 'if currecny exists in EDM fxrate then value_of_noncashleg_under_scenario * edm_fx_mid_rate_isin_main else NULL'  
,file_name							               string       comment "XML file name created in HUB"
,load_time							               timestamp    comment "Execution time in HUB"
,unique_id							               string       comment "Unique ID generated for each row in HUB"
,reporting_period_start				               date 	    comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end				               date 	    comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                      string
)
partitioned  by
(
ccp_lei					string comment "this is from reportingheader table"
,reference				string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_reportingheader_1(
ccp_lei	                string         comment 'LEI ID of CCP',
ccp_name	        	string         comment 'LEI Name  of CCP',
edm_ccp_name            string         comment 'LEI FUll Name from EDM - MOSR DB Party table in HUB',	
reporting_period_start	date           comment 'Stress test period Start date',
reporting_period_end	date           comment 'Stress test period End date',
file_name	        	string         comment "XML file name created in HUB",
load_time	        	timestamp      comment "Execution time in HUB",
unique_id	        	string         comment "Unique ID generated for each row in HUB",
reference	        	string         comment "From BEEDS manifest file- for unique idenfication of submission",
version	                int            comment "From BEEDS manifest file tag name is submissionpackversion- for unique idenfication of submission-for each resubmission the version number incremented by 1",
ingestion_id			string		   comment "The workflow ingestion_id ID generated for each ingestion"
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");

CREATE TABLE IF NOT EXISTS ti_lq_reverserepoinvestments_1
(
unique_instrument_id					                   int
,reverserepo_trade_id					                   string
,reverserepo_type										   string                              
,reverserepo_collateral_type			                   string
,reverserepo_counterparty_lei			                   string
,edm_reverserepo_counterparty_full_name                    string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_counterparty_ultimate_parent_full_name    string         comment "LEI Parent Full Name from EDM Party"
,reverserepo_investmentagent_na_flag	                   String
,reverserepo_investmentagent_lei		                   string
,edm_reverserepo_investmentagent_full_name                 string         comment "LEI Full Name from EDM Party"
,edm_reverserepo_investmentagent_ultimate_parent_full_name string         comment "LEI Parent Full Name from EDM Party"
,settlement_status_flag					                   boolean
,settlement_dateleg_1					                   date
,settlement_dateleg_2					                   date
,cash_iso_currency						                   string         
,cash_iso_currency_exists_edm                              boolean        comment "True if curreny exixts in EDM Currency else False"
,cash_amountleg_1						                   decimal(38,2)
,cash_amountleg_2						                   decimal(38,2)
,edm_fx_mid_rate_leg_exists					           boolean        comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_leg				                       decimal(38,12) comment "Midrate from EDM Fxrate if exixts  else NULL"
,cash_amountleg_1_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,cash_amountleg_2_gbp                                      decimal(38,2)  comment "Midrate * cash_amountleg_1  NULL if midrate is NULL"
,collateral_isin						                   string
,collateral_maturity_date				                   date
,collateral_iso_country_code			                   string
,collateral_iso_country_code_exists_edm                    boolean        comment "True if Three digit Country code exixts in EDM Country else False"
,collateral_iso_currency				                   string
,collateral_iso_currency_exists_edm                        boolean        comment "True if curreny exixts in EDM Currency else False"
,collateral_market_value				                   decimal(38,2)
,edm_fx_mid_rate_market_value_exists					   boolean         comment "True if fxmidrate exixts in EDM fxrates else False"
,edm_fx_mid_rate_market_value				               decimal(38,12)  comment "Midrate from EDM Fxrate if exixts  else NULL"
,collateral_market_value_gbp                               decimal(38,2)   comment "Midrate * edm_fx_mid_rate_market_value  NULL if midrate is NULL"
,collateral_custodian_lei				                   string
,edm_collateral_custodian_full_name                        string          comment "LEI Full Name from EDM Party"               
,edm_collateral_custodian_ultimate_parent_full_name        string          comment "LEI Parent Full Name from EDM Party"
,scenario_id							                   int
,collateral_stressed_scenario_value		                   decimal(38,2)
,collateral_stressed_scenario_value_gbp                    decimal(38,2) comment "Midrate * collateral_stressed_scenario_value  NULL if midrate is NULL"
,file_name								                   string        comment "XML file name created in HUB"
,load_time												   timestamp     comment "Execution time in HUB"
,unique_id								                   string        comment "Unique ID generated for each row in HUB"
,reporting_period_start					                   date 	     comment "this is from reportingheader table - format YYYY-MM-DD"
,reporting_period_end					                   date 	     comment "this is from reportingheader table - format YYYY-MM-DD" 
,edm_ccp_name                                              string        comment "EDM Party CCP Full Name"
)
partitioned  by
(
ccp_lei									string comment "this is from reportingheader table"
,reference								string comment "From BEEDS manifest file - for unique idenfication of submission"
,version                                int    comment "From BEEDS manifest file tag name is submissionpackversion - for unique idenfication of submission-for each resubmission the version number incremented by 1"    
)
stored as orc
TBLPROPERTIES (
    "'orc.compress'='SNAPPY'");	