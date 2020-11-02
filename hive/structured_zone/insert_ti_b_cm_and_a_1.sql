INSERT INTO ${hiveconf:sz_db}.ti_b_cm_and_a_1 PARTITION(`ccp_name`)
SELECT REGEXP_REPLACE(reflect('java.util.UUID','randomUUID'), '-', '') AS `unique_id`,
    SPLIT(input__file__name, '[/]')[9] AS `file_name`,
    REGEXP_EXTRACT(input__file__name, '(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})') AS `file_submission_date`,
    CURRENT_TIMESTAMP AS `file_ingestion_date`,
    `default_fund` string,
    `clearing_service` string,
    `clearing_member_lei` string,
    `account_type` string,
    `account_id` string,
    `initial_margin_currency` string,
    `p_and_l_amount_scenario_1` string,
    `p_and_l_amount_scenario_2` string,
    REGEXP_EXTRACT(input__file__name, '/(.*?)(CMECE|LCHL|ICEU|LMEC)', 2) AS `ccp_name`
FROM ${hiveconf:rawz_db}.te_b_cm_and_a_1;