SHOW DATABASES;

ALTER TABLE boe_{env}_ccpsst_consume{non_prod_dummy_suffix}.ti_cr_account_position_fx_1 ADD COLUMNS
(
 quote_iso_currency_1 STRING
);
