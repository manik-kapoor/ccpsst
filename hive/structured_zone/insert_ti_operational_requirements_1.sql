INSERT INTO ${hiveconf:sz_db}.ti_operational_requirements_1 PARTITION(`ccp_name`)
SELECT REGEXP_REPLACE(reflect('java.util.UUID','randomUUID'), '-', '') AS `unique_id`,
    SPLIT(input__file__name, '[/]')[9] AS `file_name`,
    REGEXP_EXTRACT(input__file__name, '(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})') AS `file_submission_date`,
    CURRENT_TIMESTAMP AS `file_ingestion_date`,
    `ccp` string,
    `impact` string,
    `value` string,
    `currency` string,
     from_unixtime(unix_timestamp(`date` ,'dd/MM/yyyy'), 'yyyy-MM-dd') AS `date`,
    REGEXP_EXTRACT(input__file__name, '/(.*?)(CMECE|LCHL|ICEU|LMEC)', 2) AS `ccp_name`
FROM ${hiveconf:rawz_db}.te_operational_requirements_1;