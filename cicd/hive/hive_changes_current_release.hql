SHOW DATABASES;

ALTER TABLE boe_{env}_ccpsst_structured.ti_cr_account_position_fx_1 ADD COLUMNS
(
 quote_iso_currency_1 STRING
);

ALTER TABLE boe_{env}_ccpsst_refined.ti_cr_account_position_fx_1 ADD COLUMNS
(
 quote_iso_currency_1 STRING
);

ALTER TABLE boe_{env}_ccpsst_consume.ti_cr_account_position_fx_1 ADD COLUMNS
(
 quote_iso_currency_1 STRING
);