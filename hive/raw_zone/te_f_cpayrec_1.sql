USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_f_cpayrec_1(
    `date` string,
    `scenario` string,
    `default_fund` string,
    `clearing_service` string,
    `clearing_member_lei` string,
    `account_type` string,
    `account_id` string,
    `flow_type` string,
    `direction` string,
    `currency` string,
    `amount` string,
    `associated_payment_bank` string,
    `payment_bank_lei` string,
    `backup_payment_bank_lei` string
)
ROW FORMAT SERDE
    'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'quoteChar'='\"',
    'separatorChar'=',')
STORED AS INPUTFORMAT
    'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT
    'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/f_cpayrec/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');