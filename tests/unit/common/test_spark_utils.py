import os

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

from app.common.utils import spark_utils
from cicd.utilities.hive import drop_database
from app.common.utils.spark_utils import compare_row_count
from tests import session as hc, hws, sc
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

my_path = "file://" + os.path.abspath(os.path.dirname(__file__))
database = "spark_db"

class TestSparkUtils(EtlFrameworkSparkTestCase):

    @classmethod
    def tearDownClass(self):
        sc.stop()
        drop_database(hws, database)

    @staticmethod
    def create_dataframe():
        data = [
            ('ds_name_1', 'tg_db1', "tg_tb1", "wbv1")
        ]

        schema = StructType([
            StructField("column_1", StringType(), False),
            StructField("column_2", StringType(), False),
            StructField("column_3", StringType(), False),
            StructField("column_4", StringType(), False)
        ])

        df = hc.createDataFrame(data, schema)
        return df

    def test_move_spark_column_to_first_place(self):
        schema = StructType([
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False),
            StructField("rule_id", StringType(), False)
        ])

        data = [
            ('rules_1_short_V1', '2020-01-01', '1'),
            ('rules_1_short_V1', '2020-01-01', '2')
        ]
        df = hc.createDataFrame(data, schema)

        actual = spark_utils.move_spark_columns_to_first_place(df, ['rule_id'])

        expected_schema = StructType([
            StructField("rule_id", StringType(), False),
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False)
        ])

        expected_data = [
            ('1', 'rules_1_short_V1', '2020-01-01'),
            ('2', 'rules_1_short_V1', '2020-01-01')
        ]
        expected = hc.createDataFrame(expected_data, expected_schema)
        self.assertDataFrameEqual(expected, actual)

    def test_move_spark_columns_to_first_place(self):
        schema = StructType([
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False),
            StructField("rule_id", StringType(), False),
            StructField("rule_description", StringType(), False)

        ])

        data = [
            ('rules_1_short_V1', '2020-01-01', '1', 'test'),
            ('rules_1_short_V1', '2020-01-01', '2', 'test')
        ]
        df = hc.createDataFrame(data, schema)

        actual = spark_utils.move_spark_columns_to_first_place(df, ['rule_id', 'rule_description'])

        expected_schema = StructType([
            StructField("rule_id", StringType(), False),
            StructField("rule_description", StringType(), False),
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False)
        ])

        expected_data = [
            ('1', 'test', 'rules_1_short_V1', '2020-01-01'),
            ('2', 'test', 'rules_1_short_V1', '2020-01-01')

        ]
        expected = hc.createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(expected, actual)

    def test_check_if_dataframe_column_has_value_should_return_true_if_it_has(self):
        schema = StructType([
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False),
            StructField("rule_id", StringType(), False),
            StructField("rule_description", StringType(), False)
        ])

        data = [
            ('rules_1_short_V1', '2020-01-01', '1', 'test'),
            ('rules_1_short_V1', '2020-01-01', '2', 'test')
        ]
        df = hc.createDataFrame(data, schema)

        self.assertTrue(spark_utils.dataframe_column_has_value(df, 'ruleset_name', 'rules_1_short_V1'))

    def test_check_if_dataframe_column_has_value_should_return_false_when_value_not_exists(self):
        schema = StructType([
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False),
            StructField("rule_id", StringType(), False),
            StructField("rule_description", StringType(), False)
        ])

        data = [
            ('rules_1_short_V1', '2020-01-01', '1', 'test'),
            ('rules_1_short_V1', '2020-01-01', '2', 'test')
        ]
        df = hc.createDataFrame(data, schema)
        self.assertFalse(spark_utils.dataframe_column_has_value(df, 'ruleset_name', 'non_existant_rules'))

    def test_get_columns_from_table_missing_from_dataframe(self):
        test_df = self.create_dataframe()
        tmp_table = 'tmp_table'
        hws.createDatabase(database, True)
        hws.setDatabase(database)
        sql = """
                        CREATE TABLE IF NOT EXISTS %s.%s
                        (
                            column_1 STRING,
                            column_2 STRING,
                            column_3 STRING,                            
                            column_4 STRING                                          
                        )
                        stored as orc
                        """ % (
        database, tmp_table)
        hws.executeUpdate(sql)
        data = [('wbv1', "tg_db1")]

        schema = StructType([
            StructField("column_1", StringType(), False),
            StructField("column_2", StringType(), False),
        ])
        df = hc.createDataFrame(data, schema)

        actual = spark_utils.get_columns_from_table_missing_from_dataframe(hws=hws, table=tmp_table, dataframe=df)
        expected = [('column_3', StringType()), ('column_4', StringType())]

        self.assertEquals(expected, actual)

    def test_add_submission_date_from_filename(self):
        data = [
            ('wbv1', 'CMECE_f_cpayrec_2019-01-29T101010_V6.csv'),
            ('wbv2', 'CMECE_f_cpayrec_2019-01-30T101010_V6.csv')
        ]

        schema = StructType([
            StructField("col_1", StringType(), False),
            StructField("filename", StringType(), False)
        ])

        expected_data = [
            ('wbv1', 'CMECE_f_cpayrec_2019-01-29T101010_V6.csv', '2019-01-29T101010'),
            ('wbv2', 'CMECE_f_cpayrec_2019-01-30T101010_V6.csv', '2019-01-30T101010')
        ]

        expected_schema = StructType([
            StructField("col_1", StringType(), False),
            StructField("filename", StringType(), False),
            StructField("submission_date", StringType(), False)
        ])

        expected_df = hc.createDataFrame(expected_data, expected_schema)

        df = hc.createDataFrame(data, schema)
        actual_df = spark_utils.add_column_with_regex(df=df,
                                                      column_name='submission_date',
                                                      value='filename',
                                                      regex='(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})')

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_cast_dataframe_columns(self):
        df = hc.createDataFrame([('a', '2020-01-01', '1')], ['col1', 'col2', 'col3'])
        actual_df = spark_utils.cast_columns(df, ['col2,date', 'col3,integer'])

        expected = StructType([
            StructField('col1', StringType()),
            StructField('col2', DateType()),
            StructField('col3', IntegerType())
        ])

        self.assertEquals(actual_df.schema, expected)

    def test_cast_dataframe_columns_when_a_column_does_not_exist_should_filter_it(self):
        df = hc.createDataFrame([('a', '2020-01-01', '1')], ['col1', 'col2', 'col3'])
        actual_df = spark_utils.cast_columns(df, ['col2,date', 'col3,integer', 'col4,decimal'])

        expected = StructType([
            StructField('col1', StringType()),
            StructField('col2', DateType()),
            StructField('col3', IntegerType())
        ])

        self.assertEquals(actual_df.schema, expected)

    def test_check_if_column_is_null_should_return_false_if_there_are_values_on_column(self):
        data = [
            ('a', '2020-01-01', '1'),
            ('a', None, '1')
        ]
        df = hc.createDataFrame(data, ['col1', 'col2', 'col3'])
        self.assertFalse(spark_utils.is_column_null(df, 'col2'))

    def test_check_if_column_is_null_should_return_true_if_all_values_are_null_on_column(self):
        data = [
            ('a', None, '1'),
            ('a', None, '1')
        ]
        fields = [
            StructField('col1', StringType()),
            StructField('col2', StringType()),
            StructField('col3', StringType())
        ]
        schema = StructType(fields)

        df = hc.createDataFrame(data, schema)

        self.assertTrue(spark_utils.is_column_null(df, 'col2'))

    def test_join_dataframe_to_another(self):
        data = [
            ('a', 'row1', '1'),
            ('a', 'row2', '1')
        ]
        fields = [
            StructField('col1', StringType()),
            StructField('col2', StringType()),
            StructField('col3', StringType())
        ]
        schema = StructType(fields)

        df1 = hc.createDataFrame(data, schema)

        data_1 = [
            ('value1', 'row1', '1')
        ]
        fields_1 = [
            StructField('col4', StringType()),
            StructField('col5', StringType()),
            StructField('col6', StringType())
        ]
        schema_1 = StructType(fields_1)

        df2 = hc.createDataFrame(data_1, schema_1)

        expected_data = [
            ('a', 'row1', '1', 'value1'),
            ('a', 'row2', '1', 'value1')
        ]

        expected_fields = [
            StructField('col1', StringType()),
            StructField('col2', StringType()),
            StructField('col3', StringType()),
            StructField('col4', StringType())
        ]
        expected_schema = StructType(expected_fields)

        expected_df = hc.createDataFrame(expected_data, expected_schema)
        actual = spark_utils.add_columns_from_other_dataframe(df1, df2, ['col4'])
        self.assertDataFrameEqual(expected_df, actual)

    def test_join_dataframe_to_another_with_multiple_columns(self):
        data = [
            ('a', 'row1', 1),
            ('b', 'row2', 2),
            ('c', 'row3', 3)
        ]
        fields = [
            StructField('col1', StringType()),
            StructField('col2', StringType()),
            StructField('col3', IntegerType())
        ]
        schema = StructType(fields)

        df1 = hc.createDataFrame(data, schema)

        data_1 = [
            ('value1', 'row1', 'abc'),
            ('value2', 'row2', 'def')
        ]
        fields_1 = [
            StructField('col4', StringType()),
            StructField('col5', StringType()),
            StructField('col6', StringType())
        ]
        schema_1 = StructType(fields_1)

        df2 = hc.createDataFrame(data_1, schema_1)

        expected_data = [
            ('a', 'row1', 1, 'value1', 'row1'),
            ('a', 'row1', 1, 'value2', 'row2'),
            ('b', 'row2', 2, 'value1', 'row1'),
            ('b', 'row2', 2, 'value2', 'row2'),
            ('c', 'row3', 3, 'value1', 'row1'),
            ('c', 'row3', 3, 'value2', 'row2')

        ]

        expected_fields = [
            StructField('col1', StringType()),
            StructField('col2', StringType()),
            StructField('col3', IntegerType()),
            StructField('col4', StringType()),
            StructField('col5', StringType())
        ]
        expected_schema = StructType(expected_fields)

        expected_df = hc.createDataFrame(expected_data, expected_schema)
        actual = spark_utils.add_columns_from_other_dataframe(df1, df2, ['col4', 'col5'])

        self.assertDataFrameEqual(expected_df, actual)

    def test_check_if_dataframe_is_non_empty(self):
        data = [
            ('a', '2020-01-01', '1'),
            ('a', None, '1')
        ]
        empty_dataset = []

        df = hc.createDataFrame(data, ['col1', 'col2', 'col3'])
        df_empty = hc.createDataFrame(empty_dataset, StructType([StructField('col1', StringType())]))

        self.assertFalse(spark_utils.is_dataframe_non_empty(df_empty))
        self.assertTrue(spark_utils.is_dataframe_non_empty(df))

    def test_compare_record_count_of_two_dataframes_match(self):
        table_1 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                    'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        table_2 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                    'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        fields = [
            StructField('DEFAULTFUND', StringType()),
            StructField('CLEARINGSERVICE', StringType()),
            StructField('CLEARINGMEMBER_LEI', StringType()),
            StructField('EDM_CLEARINGMEMBER_FULLNAME', StringType()),
            StructField('EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULLNAME', StringType()),
            StructField('ACCOUNT_TYPE', StringType()),
            StructField('OTHERACCOUNT_TYPE', StringType()),
            StructField('ACCOUNT_ID', StringType()),
            StructField('FILE_NAME', StringType())
        ]

        schema = StructType(fields)
        df1 = hc.createDataFrame(table_1, schema)
        df2 = hc.createDataFrame(table_2, schema)

        expected_result = True
        actual_result = compare_row_count(df1, df2)

        self.assertEqual(expected_result, actual_result)

    def test_compare_record_count_of_two_dataframes_mismatch(self):
        table_1 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                    'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        table_2 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                    'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2'),
                   ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_fullname',
                    'edm_clearingmember_ultimateparent_fullname', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')
                   ]
        fields = [
            StructField('DEFAULTFUND', StringType()),
            StructField('CLEARINGSERVICE', StringType()),
            StructField('CLEARINGMEMBER_LEI', StringType()),
            StructField('EDM_CLEARINGMEMBER_FULLNAME', StringType()),
            StructField('EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULLNAME', StringType()),
            StructField('ACCOUNT_TYPE', StringType()),
            StructField('OTHERACCOUNT_TYPE', StringType()),
            StructField('ACCOUNT_ID', StringType()),
            StructField('FILE_NAME', StringType())
        ]

        schema = StructType(fields)
        df1 = hc.createDataFrame(table_1, schema)
        df2 = hc.createDataFrame(table_2, schema)

        expected_result = False
        actual_result = compare_row_count(df1, df2)

        self.assertEqual(expected_result, actual_result)
