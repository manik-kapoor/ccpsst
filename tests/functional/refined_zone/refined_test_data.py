from datetime import datetime
from decimal import Decimal
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, DecimalType, BooleanType

from app.refined_zone.tables.enrichment.country_codes import CountryCodesTable as count_codes
from app.refined_zone.tables.enrichment.currency_codes import CurrencyCodesTable as curr_codes
from app.refined_zone.tables.enrichment.fxrates import FXRates as FX_TBL
from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b

from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import get_table_partitions, create_empty_hive_table_with_partition, \
    create_empty_hive_table, read_dataframe_from_hive_table, write_dataframe_to_hive_table


def get_currency_codes(sparkSession):
    data = [
        ('INR', '2020-01-01'),
        ('GBP', '2020-01-01'),
        ('USD', '2020-01-01')
    ]

    fields = [
        StructField(curr_codes.CURRENCY_CODE, StringType()),
        StructField(curr_codes.FILE_DATE, StringType())
    ]

    schema = StructType(fields)

    return sparkSession.createDataFrame(data, schema)


def create_currency_table(hws, sparkSession, database, table):
    columns, partitions = [], []
    columns.append((curr_codes.CURRENCY_CODE, "STRING"))
    partitions.append((curr_codes.FILE_DATE, "STRING"))

    create_empty_hive_table_with_partition(hws=hws,
                                           database=database,
                                           table=table,
                                           columns=columns,
                                           partitions=partitions)

    write_dataframe_to_hive_table(get_currency_codes(sparkSession), database, table, HIVE_APPEND,
                                  partitions=[curr_codes.FILE_DATE])


def get_country_codes(sparkSession):
    data = [
        ('IND', '2020-01-01')
    ]

    fields = [
        StructField(count_codes.ISO_3_DIGIT_CODE, StringType()),
        StructField(count_codes.FILE_DATE, StringType())
    ]

    schema = StructType(fields)
    return sparkSession.createDataFrame(data, schema)


def create_country_table(hws, sparkSession, database, table):
    columns, partitions = [], []
    columns.append((count_codes.ISO_3_DIGIT_CODE, "STRING"))
    partitions.append((count_codes.FILE_DATE, "STRING"))

    create_empty_hive_table_with_partition(hws=hws,
                                           database=database,
                                           table=table,
                                           columns=columns,
                                           partitions=partitions)

    write_dataframe_to_hive_table(get_country_codes(sparkSession), database, table, HIVE_APPEND,
                                  partitions=[count_codes.FILE_DATE])


def get_fx_rates(sparkSession):
    data = [
        ('GBP', 'GBP', 'BOE', Decimal('3.13'), datetime.strptime('2020-11-12', '%Y-%m-%d')),
        ('EUR', 'CAD', 'BLOOMBERG', Decimal('1.03'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
        ('GBP', 'GBP', 'BoE', Decimal('5.31'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
        ('GBP', 'GBP', 'BoE', Decimal('7.29'), datetime.strptime('2019-01-21', '%Y-%m-%d')),
        ('GBP', 'NOK', 'REUTERS', Decimal('4.39'), datetime.strptime('2020-01-01', '%Y-%m-%d')),
        ('GBP', 'NZD', 'BLOOMBERG', Decimal('2.30'), datetime.strptime('2020-01-01', '%Y-%m-%d'))
    ]

    fields = [
        StructField(FX_TBL.BASE_CURRENCY_CODE, StringType()),
        StructField(FX_TBL.QUOTE_CURRENCY_CODE, StringType()),
        StructField(FX_TBL.DATA_PROVIDER, StringType()),
        StructField(FX_TBL.MID_PRICE, DecimalType(38, 2)),
        StructField(FX_TBL.PRICE_DATE, DateType())

    ]

    schema = StructType(fields)
    return sparkSession.createDataFrame(data, schema)


def create_fx_table(hws, sparkSession, database, table):
    columns, partitions = [], []
    columns.append((FX_TBL.BASE_CURRENCY_CODE, "STRING"))
    columns.append((FX_TBL.QUOTE_CURRENCY_CODE, "STRING"))
    columns.append((FX_TBL.DATA_PROVIDER, "STRING"))
    columns.append((FX_TBL.MID_PRICE, "DECIMAL(38, 2)"))
    partitions.append((FX_TBL.PRICE_DATE, "DATE"))

    create_empty_hive_table_with_partition(hws=hws,
                                           database=database,
                                           table=table,
                                           columns=columns,
                                           partitions=partitions)

    write_dataframe_to_hive_table(get_fx_rates(sparkSession), database, table, HIVE_APPEND,
                                  partitions=[FX_TBL.PRICE_DATE])


def get_party_dataframe(sparkSession):
    data = [
        (300078321, '213800UC9Y217JGUQ791', 'CME', 'file_n', 300055783, 'LJ', 'LCZ7XYGSLJUHFXXNXD88', '2020-01-01'),
        (301022397, 'LCZ7XYGSLJUHFXXNXD88', 'CME Gr', 'file_n', None, 'LJ', 'UC', '2020-01-01'),
        (300055783, '213800LG4U725KXYFF25', 'Nex', 'file_n', None, 'LJ', 'UC', '2020-01-01'),
        (500000000, '512392UC9Y217JGUQ791', 'OWI', 'file_n', 122222222, 'LJ', 'UC', '2020-01-01'),
        (122222222, '90910930819ISIJIJE12', 'IDE', 'file_n', None, 'LJ', 'UC', '2020-01-01'),
        (122222221, '90910930819ISIJIJE11', 'IDE', 'file_n', 122222221, 'LJ', 'UC', '2020-01-01'),
        (122222111, '90910930819ISIJIJE13', 'Nex', 'file_n', 122221111, 'LJ', 'UC', '2020-01-01')
    ]

    fields = [
        StructField(p.EDM_PARTY_IDENTIFIER, IntegerType()),
        StructField(p.LEI, StringType()),
        StructField(p.FULL_NAME, StringType()),
        StructField(p.FILE_NAME, StringType()),
        StructField(p.ULTIMATE_PARENT, IntegerType()),
        StructField(p.LEGAL_JURISDICTION, StringType()),
        StructField(p.IS_ULTIMATELY_CONSOLIDATED_BY, StringType()),
        StructField(p.FILE_DATE, StringType())
    ]

    schema = StructType(fields)
    return sparkSession.createDataFrame(data, schema)


def create_party_table(hws, sparkSession, database, table):
    columns, partitions = [], []
    columns.append((p.EDM_PARTY_IDENTIFIER, "INTEGER"))
    columns.append((p.LEI, "STRING"))
    columns.append((p.FULL_NAME, "STRING"))
    columns.append((p.FILE_NAME, "STRING"))
    columns.append((p.ULTIMATE_PARENT, "INTEGER"))
    columns.append((p.LEGAL_JURISDICTION, "STRING"))
    columns.append((p.IS_ULTIMATELY_CONSOLIDATED_BY, "STRING"))
    partitions.append((p.FILE_DATE, "STRING"))

    create_empty_hive_table_with_partition(hws=hws,
                                           database=database,
                                           table=table,
                                           columns=columns,
                                           partitions=partitions)

    write_dataframe_to_hive_table(get_party_dataframe(sparkSession), database, table, HIVE_APPEND,
                                  partitions=[p.FILE_DATE])


def get_clearing_members_dataframe(sparkSession):
    table_b_data = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                     'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                     '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]

    fields = [
        StructField(tbl_b.DEFAULTFUND, StringType()),
        StructField(tbl_b.CLEARINGSERVICE, StringType()),
        StructField(tbl_b.CLEARINGMEMBER_LEI, StringType()),
        StructField(tbl_b.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
        StructField(tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType()),
        StructField(tbl_b.ACCOUNT_TYPE, StringType()),
        StructField(tbl_b.OTHERACCOUNT_TYPE, StringType()),
        StructField(tbl_b.ACCOUNT_ID, StringType()),
        StructField('data_file_name', StringType())
    ]

    schema = StructType(fields)
    df = sparkSession.createDataFrame(table_b_data, schema)
    dfs = {"ti_lq_clearingmembersaccounts_1": [df]}
    return dfs
