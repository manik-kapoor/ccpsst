USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_h_liqfac_1(
    `liquidity_provider_lei` string,
    `commitment_type` string,
    `security_type` string,
    `liquidity_term` string,
    `first_usable` string,
    `currency_obtained` string,
    `cash_currency_provided` string,
    `collateral_provided_country_code` string,
    `liquidity_amount` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/h_liqfac/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');