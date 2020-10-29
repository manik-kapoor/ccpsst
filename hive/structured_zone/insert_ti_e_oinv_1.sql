INSERT INTO ${hiveconf:sz_db}.ti_e_oinv_1 PARTITION(`ccp_name`)
SELECT REGEXP_REPLACE(reflect('java.util.UUID','randomUUID'), '-', '') AS `unique_id`,
    SPLIT(input__file__name, '[/]')[9] AS `file_name`,
    REGEXP_EXTRACT(input__file__name, '(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})') AS `file_submission_date`,
    CURRENT_TIMESTAMP AS `file_ingestion_date`,
    `investment_type` string,
    `investment_agent` string,
    `investment_agent_lei` string,
    `investment_counterparty_lei` string,
    `investment_custodian_lei` string,
    `investment_isin_ticker` string,
    `investment_maturity_date` string,
    `investment_country_code` string,
    `investment_cash_value_currency` string,
    `investment_cash_value` string,
    `investment_market_value` string,
    `investment_stressed_value_scenario_1` string,
    REGEXP_EXTRACT(input__file__name, '/(.*?)(CMECE|LCHL|ICEU|LMEC)', 2) AS `ccp_name`
FROM ${hiveconf:rawz_db}.te_e_oinv_1;