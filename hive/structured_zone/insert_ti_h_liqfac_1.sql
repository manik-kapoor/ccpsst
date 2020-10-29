INSERT INTO ${hiveconf:sz_db}.ti_h_liqfac_1 PARTITION(`ccp_name`)
SELECT REGEXP_REPLACE(reflect('java.util.UUID','randomUUID'), '-', '') AS `unique_id`,
    SPLIT(input__file__name, '[/]')[9] AS `file_name`,
    REGEXP_EXTRACT(input__file__name, '(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})') AS `file_submission_date`,
    CURRENT_TIMESTAMP AS `file_ingestion_date`,
    `liquidity_provider_lei` string,
    `commitment_type` string,
    `security_type` string,
    `liquidity_term` string,
    `first_usable` string,
    `currency_obtained` string,
    `cash_currency_provided` string,
    `collateral_provided_country_code` string,
    `liquidity_amount` string,
    REGEXP_EXTRACT(input__file__name, '/(.*?)(CMECE|LCHL|ICEU|LMEC)', 2) AS `ccp_name`
FROM ${hiveconf:rawz_db}.te_h_liqfac_1;