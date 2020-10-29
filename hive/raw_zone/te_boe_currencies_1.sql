USE ${hiveconf:rawz_db};

CREATE EXTERNAL TABLE IF NOT EXISTS te_boe_currencies_1(
    `date` string, 
    `spot_exchange_rate_australian_dollar_into_us_dollar_xudladd` string, 
    `spot_exchange_rate_austrian_schilling_into_us_dollar_xudlasd` string, 
    `spot_exchange_rate_brazilian_real_into_dollar_xudlbkl` string,
    `spot_exchange_rate_belgian_franc_into_us_dollar_xudlbfd` string, 
    `spot_exchange_rate_cyprus_pound_into_us_dollar_xudlbk24` string, 
    `spot_exchange_rate_czech_koruna_into_us_dollar_xudlbk27` string,
    `spot_exchange_rate_estonian_kroon_into_dollar_xudlbk32` string, 
    `spot_exchange_rate_hungarian_forint_into_dollar_xudlbk35` string, 
    `spot_exchange_rate_lithuanian_litas_into_dollar_xudlbk38` string,                     
    `spot_exchange_rate_latvian_lats_into_dollar_currency_joined_the_euro_on_01_01_2014_xudlbk43` string, 
    `spot_exchange_rate_maltese_lira_into_dollar_xudlbk46` string,
    `spot_exchange_rate_polish_zloty_into_dollar_xudlbk49` string, 
    `spot_exchange_rate_slovenian_tolar_into_dollar_xudlbk54` string, 
    `spot_exchange_rate_slovak_koruna_into_dollar_xudlbk57` string,
    `spot_exchange_rate_indian_rupee_into_dollar_xudlbk64` string, 
    `spot_exchange_rate_israeli_shekel_into_dollar_xudlbk65` string, 
    `spot_exchange_rate_malaysian_ringgit_into_dollar_xudlbk66` string,
    `spot_exchange_rate_russian_ruble_into_dollar_xudlbk69` string, 
    `spot_exchange_rate_thai_baht_into_dollar_xudlbk72` string, 
    `spot_exchange_rate_chinese_yuan_into_dollar_xudlbk73` string,
    `spot_exchange_rate_south_korean_won_into_dollar_xudlbk74` string, 
    `spot_exchange_rate_turkish_lira_into_dollar_xudlbk75` string, 
    `spot_exchange_rate_canadian_dollar_into_us_dollar_xudlcdd` string,
    `spot_exchange_rate_danish_krone_into_us_dollar_xudldkd` string, 
    `spot_exchange_rate_deutschemark_into_us_dollar_xudldmd` string, 
    `spot_exchange_rate_euro_into_us_dollar_xudlerd` string,
    `spot_exchange_rate_french_franc_into_us_dollar_xudlffd` string, 
    `spot_exchange_rate_finnish_markka_into_us_dollar_xudlfmd` string, 
    `spot_exchange_rate_sterling_into_us_dollar_xudlgbd` string,
    `spot_exchange_rate_greek_drachma_into_us_dollar_xudlgdd` string, 
    `spot_exchange_rate_hong_kong_dollar_into_us_dollar_xudlhdd` string, 
    `spot_exchange_rate_italian_lire_into_us_dollar_xudlild` string,
    `spot_exchange_rate_irish_punt_into_us_dollar_xudlipd` string, 
    `spot_exchange_rate_japanese_yen_into_us_dollar_xudljyd` string, 
    `spot_exchange_rate_new_zealand_dollar_into_us_dollar_xudlndd` string,
    `spot_exchange_rate_netherlands_guilder_into_us_dollar_xudlngd` string, 
    `spot_exchange_rate_norwegian_krone_into_us_dollar_xudlnkd` string, 
    `spot_exchange_rate_portuguese_escudo_into_us_dollar_xudlped` string,
    `spot_exchange_rate_swiss_franc_into_us_dollar_xudlsfd` string, 
    `spot_exchange_rate_singapore_dollar_into_us_dollar_xudlsgd` string, 
    `spot_exchange_rate_swedish_krona_into_us_dollar_xudlskd` string,
    `spot_exchange_rate_spanish_peseta_into_us_dollar_xudlspd` string, 
    `spot_exchange_rate_saudi_riyal_into_us_dollar_xudlsrd` string, 
    `spot_exchange_rate_taiwan_dollar_into_us_dollar_xudltwd` string,
    `spot_exchange_rate_south_african_rand_into_us_dollar_xudlzrd` string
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
    'webhdfs://hwx26hwxmaster0.datahub01.boe.bankofengland.co.uk:40070/${hiveconf:environment}/data/raw/ccpsst/boe_currencies/to_process'
TBLPROPERTIES (
    'skip.header.line.count'='1');