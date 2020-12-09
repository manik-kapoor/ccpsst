import unittest
from collections import namedtuple
from datetime import datetime

import os
import os.path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType, StructField, IntegerType, TimestampType, DoubleType, DateType
from pyspark_llap import HiveWarehouseSession, HIVE_WAREHOUSE_CONNECTOR

from app.common.utils.util_functions import delete_local_directory
from app.common.utils.utils_spark import drop_columns, explode_columns, add_filename_column, \
    add_timestamp_column, convert_column_string_to_date_format, is_schema_the_same, \
    remove_characters_from_columns, is_column_of_type, rename_columns, reorder_columns, add_optional_columns, \
    change_column_value_according_to_regex, reorder_columns_from_list, concat_columns_names_and_values, \
    merge_values_into_single_column, split_column_values_by_char, split_into_columns, replace_text_from_column_value, \
    checkpoint_dataframe, rename_flattened_columns, union_different_schema_dataframes, \
    union_different_schema_dataframes_with_null_columns, reorder_columns_according_to_table, \
    get_columns_from_table_missing_from_dataframe, has_column, join_with_table, get_dataframe_from_table, \
    is_table_exists, simple_save_as_table, lowercase_columns, is_column_null, cast_columns_to_correct_types, \
    concat_column_values_into_one, salt_column, add_unique_column, blank_as_null, df_has_columns, \
    add_static_column, get_spark_sql_data_type, df_schemas_match, mapping_structure_is_valid, \
    mapping_sources_exist_in_dataframe, mapping_inputs_unique, strftime, convert_bedrock_date_to_iso, \
    move_spark_columns_to_first_place, dataframe_column_has_value, cast_columns, add_column_with_regex, \
    compare_row_count, add_columns_from_other_dataframe, is_dataframe_non_empty

from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars

my_path = "file:///" + os.path.abspath(os.path.dirname(__file__))


class TestUtilsSpark(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        define_extra_jars()

        sparkSession = (
            SparkSession.builder
                .appName("TestEtlFramework")
                .master("yarn")
                .config("hive.exec.dynamic.partition", "true")
                .config("hive.exec.dynamic.partition.mode", "nonstrict")
                .config("spark.sql.orc.impl", "native")
                .config("spark.sql.hive.convertMetastoreOrc", "true")
                .config("spark.sql.hive.llap", "true")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.sparkSession = sparkSession
        cls.sc = cls.sparkSession.sparkContext
        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")
        cls.sc.setLogLevel("INFO")

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()

    @staticmethod
    def create_dataframe(self):
        data = [
            ('ds_name_1', 'tg_db1', "tg_tb1", "wbv1")
        ]

        schema = StructType([
            StructField("column_1", StringType(), False),
            StructField("column_2", StringType(), False),
            StructField("column_3", StringType(), False),
            StructField("column_4", StringType(), False)
        ])

        df = self.sparkSession.createDataFrame(data, schema)
        return df

    def get_test_json_dataframe(self, json={"string": "string3", "int": 3, "array": [3, 6, 9],
                                            "dict": {"key": "value3", "extra_key": "extra_value3"}}):
        rdd = self.sc.parallelize([json])
        return self.sparkSession.read.json(rdd)

    def define_table_from_json_file(self, json_path, table):
        # path = local_file + os.path.join(my_path, json_path)
        database = "test_db"
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate("drop table if exists " + table)
        self.sparkSession.read.json(json_path).write.format(HIVE_WAREHOUSE_CONNECTOR).option("table", table).save()

    def get_set_ins_flat_df(self, json_path):
        path = os.path.join(my_path, "resources/utils_spark/" + json_path)
        return self.sparkSession.read.json(path)

    def test_cache_dataframe_as_temp_table(self):
        df = self.sc.parallelize([['name1', 'name2', 'name3'], ['name3', 'name4', 'name5']]).toDF(('col1', 'col2',
                                                                                                   'col3'))
        df.cache().createOrReplaceTempView("test")
        actual = self.sparkSession.table("test").storageLevel.useMemory
        self.assertEqual(True, actual)

    def test_drop_columns_should_return_dataframe_without_name_column(self):
        column_to_drop = 'dict'
        df = drop_columns(self.get_test_json_dataframe(), [column_to_drop])
        self.assertTrue(column_to_drop not in df.columns)

    def test_drop_columns_should_return_dataframe_without_column(self):
        df = drop_columns(self.get_test_json_dataframe(), self.get_test_json_dataframe().columns)
        actual = len(df.columns)
        expected = 0
        self.assertEqual(expected, actual)

    def test_drop_two_columns_should_return_dataframe_with_two_columns(self):
        columns_to_drop = ['int', 'dict']
        df = drop_columns(self.get_test_json_dataframe(), columns_to_drop)
        actual = len(df.columns)
        expected = 2
        self.assertEqual(expected, actual)

    def test_explode_columns_should_return_dataframe_with_three_rows(self):
        columns_to_explode = ["array"]
        df = explode_columns(self.get_test_json_dataframe(), columns_to_explode)
        actual = df.count()
        expected = 3
        self.assertEqual(expected, actual)

    def test_add_filename_column_given_empty_filename_should_return_dataframe_with_filename_column_and_empty_value(
            self):
        df = add_filename_column(self.get_test_json_dataframe())
        filename_column = "file_name"
        self.assertTrue(filename_column in df.columns)

    def test_add_filename_column_given_json_file_should_return_dataframe_with_filename_column_and_correct_value(
            self):
        filename = "test_util_functions_spark_fx_rates.json"
        df = add_filename_column(
            self.sparkSession.read.json(os.path.join("resources/utils_spark/%s" % filename)))
        actual = df.first().asDict().get("file_name")
        expected = filename
        self.assertEquals(expected, actual)

    def test_add_filename_column_given_a_file_it_should_return_dataframe_with_filename_column_and_value(self):
        path = "resources/utils_spark/test.json"
        test_json_df = self.sparkSession.read.json(os.path.join(path))
        filename = "test.json"
        df = add_filename_column(test_json_df)
        filename_column = "file_name"
        actual = df.select(filename_column).collect()[0].asDict()[filename_column]
        self.assertTrue(filename_column in df.columns)
        self.assertEqual(filename, actual)

    def test_add_timestamp_column(self):
        df, timestamp = add_timestamp_column(self.get_test_json_dataframe())
        insert_date = "insert_date"
        actual = df.select(insert_date).collect()[0].asDict()[insert_date]
        self.assertTrue(insert_date in df.columns)
        decimal_places = 0
        self.assertAlmostEqual(timestamp, actual, decimal_places)

    def test_convert_column_string_to_date_format_given_an_empty_date_should_have_none_as_value(self):
        json = {"id": 1, "date": ""}
        df = self.get_test_json_dataframe(json=json)
        date_format = 'MM/dd/yyy'
        column = "date"
        actual = convert_column_string_to_date_format(df, column, date_format).select(
            column).collect()[0].asDict()[column]
        expected = None
        self.assertEqual(expected, actual)

    def test_convert_column_string_to_date_format_given_a_date_in_a_specific_format_should_have_column_in_date_format(
            self):
        json = {"id": 1, "date": "01/19/2018"}
        df = self.get_test_json_dataframe(json=json)
        column = "date"
        date_format = 'MM/dd/yyy'
        result_df = convert_column_string_to_date_format(df, column,
                                                         date_format).select(
            column)
        actual = result_df.select(column).collect()[0].asDict()[column]
        expected_value = "2018-01-19 00:00:00"
        self.assertEqual(expected_value, actual)

    def test_convert_column_string_to_date_format_given_a_date_in_another_format_should_have_column_in_date_format(
            self):
        json = {"id": 1, "date": "01-19-2018"}
        df = self.get_test_json_dataframe(json=json)
        column = "date"
        date_format = 'MM-dd-yyy'
        result_df = convert_column_string_to_date_format(df, column,
                                                         date_format).select(
            column)
        actual = result_df.select(column).collect()[0].asDict()[column]
        expected_value = "2018-01-19 00:00:00"
        self.assertEqual(expected_value, actual)

    def test_is_schema_the_same_should_pass(self):
        df1 = self.get_test_json_dataframe()
        actual = is_schema_the_same(df1, df1)
        self.assertTrue(actual)

    def test_is_schema_different_should_fail(self):
        json_test = {"int_a": 1, "int": 3, "array": [3, 6, 9],
                     "dict": {"key": "value3", "extra_key": "extra_value3"}}
        df1 = self.get_test_json_dataframe()
        df2 = self.get_test_json_dataframe(json=json_test)
        actual = is_schema_the_same(df1, df2)
        self.assertFalse(actual)

    def test_remove_characters_from_columns_given_a_dataframe_should_remove_characters_from_column_names(self):
        json = {"string.test": "string3", "int.test": 3, "array:test": [3, 6, 9],
                "dict:test": {"key": "value3", "extra_key": "extra_value3"}}
        df = self.get_test_json_dataframe(json=json)
        actual = set(remove_characters_from_columns(df).columns)
        expected = {"stringtest", "inttest", "arraytest", "dicttest"}
        self.assertEqual(expected, actual)

    def test_is_column_of_array_type_given_a_dataframe_with_array_column_should_return_true(self):
        json = {"string": "string3", "int": 3, "array": [3, 6, 9],
                "dict": {"key": "value3", "extra_key": "extra_value3"}}
        df = self.get_test_json_dataframe(json=json)
        actual = is_column_of_type(df, "array")
        self.assertTrue(actual)

    def test_is_column_of_array_type_given_a_dataframe_with_no_array_column_should_return_false(self):
        json = {"string": "string3", "int": 3, "array": [3, 6, 9],
                "dict": {"key": "value3", "extra_key": "extra_value3"}}
        df = self.get_test_json_dataframe(json=json)
        actual = is_column_of_type(df, "string")
        self.assertFalse(actual)

    def test_rename_columns_given_a_list_of_tuples_should_rename_columns(self):
        json_tuples = {"tuples": ["column1,new_column1", "column2,new_column2"]}
        json = {"column1": "test", "column2": 3}
        df = self.get_test_json_dataframe(json=json)
        actual = set(rename_columns(df, json_tuples["tuples"]).columns)
        expected = {"new_column1", "new_column2"}
        self.assertEqual(expected, actual)

    def test_reorder_columns_given_list_of_columns_should_return_reordered_dataframe(self):
        json_tuples = {"tuples": ["column2,column2", "column1,column1"]}
        json = {"column1": "test", "column2": 3}
        df = self.get_test_json_dataframe(json=json)
        actual = reorder_columns(df, json_tuples.get("tuples")).columns
        self.assertEqual(df.columns[0], actual[1])
        self.assertEqual(df.columns[1], actual[0])

    def test_add_optional_columns_given_df_and_a_list_of_column_names_should_return_df_with_new_columns(self):
        json = {"column1": "test"}
        df = self.get_test_json_dataframe(json=json)
        optional_columns = ["column2", "column3"]
        actual = set(add_optional_columns(df, optional_columns).columns)
        expected = {"column1", "column2", "column3"}
        self.assertEqual(expected, actual)

    def test_add_optional_columns_given_df_with_all_optional_columns_and_a_list_of_column_names_should_return_df(self):
        json = {"column1": "test", "column2": 3, "column3": 0.9}
        df = self.get_test_json_dataframe(json=json)
        optional_columns = ["column2", "column3"]
        actual = set(add_optional_columns(df, optional_columns).columns)
        expected = {"column1", "column2", "column3"}
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_should_return_df_with_column_value_as_xml_file_name_only(self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1_20190403151312.xml"
        expected = "NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1_20190403151312.xml"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        actual = \
            change_column_value_according_to_regex(df).select(file_name_column).collect()[
                0].asDict()[
                file_name_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_filename_without_timestamp_should_return_df_with_column_value_as_xml_file_name_only(
            self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        expected = "NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        actual = \
            change_column_value_according_to_regex(df).select(file_name_column).collect()[
                0].asDict()[
                file_name_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_filename_without_timestamp_and_without_beeds_should_return_df_with_column_value_as_xml_file_name_only(
            self):
        file_name_value = "NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        expected = "NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        actual = \
            change_column_value_according_to_regex(df).select(file_name_column).collect()[
                0].asDict()[
                file_name_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_version_pattern_should_return_df_with_version_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_0010_20190403151312.xml"
        expected = "0010"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        version_column = "version"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern=r"(\d{4}-Q[1-4])_([0-9]+)",
                                                        regex_group_number=2,
                                                        new_column_name="version"
                                                        ).select(version_column).collect()[
            0].asDict()[
            version_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_version_pattern_and_filename_without_timestamp_should_return_df_with_version_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_0010.xml"
        expected = "0010"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        version_column = "version"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern="(\d{4}-Q[1-4])_([0-9]+)",
                                                        regex_group_number=2,
                                                        new_column_name="version"
                                                        ).select(version_column).collect()[
            0].asDict()[
            version_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_quarter_pattern_should_return_df_with_quarter_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1_20190403151312.xml"
        expected = "2019-Q1"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        quarter_column = "year_quarter"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern="(\d{4})-Q[1-4]",
                                                        regex_group_number=0,
                                                        new_column_name="year_quarter").select(
            quarter_column).collect()[0].asDict()[
            quarter_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_quarter_pattern_and_filename_without_timestamp_should_return_df_with_quarter_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "SPV_1000001857_2018-09-04_11-17-14_NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        expected = "2019-Q1"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        quarter_column = "year_quarter"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern="(\d{4})-Q[1-4]",
                                                        regex_group_number=0,
                                                        new_column_name="year_quarter").select(
            quarter_column).collect()[0].asDict()[
            quarter_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_quarter_pattern_and_esma_filename_without_timestamp_should_return_df_with_quarter_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "CSDR9_FDBISR_NCAFR_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        expected = "2019-Q1"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        quarter_column = "year_quarter"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern="(\d{4})-Q[1-4]",
                                                        regex_group_number=0,
                                                        new_column_name="year_quarter").select(
            quarter_column).collect()[0].asDict()[
            quarter_column]
        self.assertEqual(expected, actual)

    def test_change_column_value_according_to_regex_given_quarter_pattern_and_esma_filename_without_timestamp_should_return_df_with_lei_column_with_value_extracted_from_file_name_column(
            self):
        file_name_value = "CSDR9_FDBISR_NCAFR_FR-3157006IAVSO21FPLG03-2019-Q1_1.xml"
        expected = "3157006IAVSO21FPLG03"
        file_name_column = "filename"
        json = {"column1": "test", "column2": 3, "column3": 0.9, file_name_column: file_name_value}
        df = self.get_test_json_dataframe(json=json)
        quarter_column = "year_quarter"
        actual = change_column_value_according_to_regex(dataframe=df,
                                                        pattern="-([A-Z0-9]{1,20})-(\d{4})-Q[1-4]",
                                                        regex_group_number=1,
                                                        new_column_name="year_quarter").select(
            quarter_column).collect()[0].asDict()[
            quarter_column]
        self.assertEqual(expected, actual)

    def test_reorder_columns_from_list_given_dataframe_and_list_columns_should_reorder_dataframe(self):
        json = {"column1": "test", "column2": 3, "column3": 0.9}
        df = self.get_test_json_dataframe(json=json)
        columns = ["column2", "column1"]
        actual = set(reorder_columns_from_list(df, columns).columns)
        expected = {"column3", "column2", "column1"}
        self.assertEqual(expected, actual)

    def test_concat_columns_names_and_values_given_a_dataframe_and_column_list_should_return_dataframe_with_concat_column(
            self):
        json = [
            {"id": 1, "cX_scX_tX_stX_val": 0.1, "cX_scX_tX_stX_vol": 1},
            {"id": 2, "cX_scX_tX_stX_val": 0.2, "cX_scX_tX_stX_vol": 2}]
        df = self.get_test_json_dataframe(json=json)
        concat_cols = [col for col in df.columns if "id" not in col]
        actual = concat_columns_names_and_values(df, concat_cols).collect()
        Row = namedtuple("Row", "cX_scX_tX_stX_val cX_scX_tX_stX_vol id")
        expected = [Row(u'cX_scX_tX_stX_val=0.1', u'cX_scX_tX_stX_vol=1', 1),
                    Row(u'cX_scX_tX_stX_val=0.2', u'cX_scX_tX_stX_vol=2', 2)]
        self.assertEqual(expected, actual)

    def test_merge_values_into_single_column_given_dataframe_and_columns_should_return_dataframe_with_one_column_with_all_values(
            self):
        json = [
            {"id": 1, "cX_scX_tX_stX_val": 0.1, "cX_scX_tX_stX_vol": 1},
            {"id": 2, "cX_scX_tX_stX_val": 0.2, "cX_scX_tX_stX_vol": 2}]
        df = self.get_test_json_dataframe(json=json)
        concat_cols = [col for col in df.columns if "id" not in col]
        df_result = concat_columns_names_and_values(df, concat_cols)
        actual = merge_values_into_single_column(df_result, concat_cols, "merged").collect()
        Row = namedtuple("Row", "id merged")
        expected = [Row(1, u'cX_scX_tX_stX_val=0.1,cX_scX_tX_stX_vol=1'),
                    Row(2, u'cX_scX_tX_stX_val=0.2,cX_scX_tX_stX_vol=2')]
        self.assertEqual(expected, actual)

    def test_split_column_values_by_char_given_dataframe_column_name_and_char_should_return_dataframe_with_array_object(
            self):
        column_name = "merged"
        json = [
            {"id": 1, column_name: "cX_scX_tX_stX_val=0.1,cX_scX_tX_stX_vol=1"},
            {"id": 2, column_name: "cX_scX_tX_stX_val=0.2,cX_scX_tX_stX_vol=2"}]
        df = self.get_test_json_dataframe(json=json)
        actual = split_column_values_by_char(df, column_name).collect()
        Row = namedtuple("Row", "id merged")
        expected = [Row(1, [u'cX_scX_tX_stX_val=0.1', u'cX_scX_tX_stX_vol=1']),
                    Row(2, [u'cX_scX_tX_stX_val=0.2', u'cX_scX_tX_stX_vol=2'])]
        self.assertEqual(expected, actual)

    def test_split_into_columns_given_dataframe_column_name_separator_and_resulting_columns_should_return_dataframe_with_new_columns_with_splitted_values(
            self):
        column_name = "merged"
        json = [
            {"id": 1, column_name: "cX_scX_tX_stX_val=0.1"},
            {"id": 1, column_name: "cX_scX_tX_stX_vol=1"},
            {"id": 2, column_name: "cX_scX_tX_stX_val=0.2"},
            {"id": 2, column_name: "cX_scX_tX_stX_vol=2"}]
        df = self.get_test_json_dataframe(json=json)
        resulting_columns = ["column_name", "value"]
        actual = split_into_columns(df, resulting_columns).collect()
        Row = namedtuple("Row", "id column_name value")
        expected = [Row(1, u'cX_scX_tX_stX_val', 0.1),
                    Row(1, u'cX_scX_tX_stX_vol', 1),
                    Row(2, u'cX_scX_tX_stX_val', 0.2),
                    Row(2, u'cX_scX_tX_stX_vol', 2)]
        self.assertEqual(expected, actual)

    def test_replace_text_from_column_value_given_dataframe_filename_column_regex_and_replacement_should_return_dataframe_with_changed_value(
            self):
        filename = "NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_1_20190403151312.xml"
        column = "filename"
        json = [{"id": 1, "cX_scX_tX_stX_val": 0.1, "cX_scX_tX_stX_vol": 1, column: filename}]
        df = self.get_test_json_dataframe(json=json)
        actual = replace_text_from_column_value(dataframe=df).select(column).collect()
        Row = namedtuple("Row", column)
        expected = [Row(u'NCAFR_DATISR_CSDR9_FR-3157006IAVSO21FPLG03-2019-Q1_20190403151312.xml')]
        self.assertEqual(expected, actual)

    def test_checkpoint_dataframe_given_dataframe_and_hdfs_directory_should_return_checkpoint_rdd_and_schema(self):
        json = [
            {"id": 1, "value": "one"},
            {"id": 1, "value": "two"}]
        df = self.get_test_json_dataframe(json=json)
        checkpoint_directory = os.path.join("resources/utils_spark/checkpoint/")
        checkpoint_rdd = checkpoint_dataframe(
            spark_context=self.sc,
            dataframe=df,
            checkpoint_directory=checkpoint_directory)
        self.sparkSession.createDataFrame(checkpoint_rdd.rdd, checkpoint_rdd.schema).count()
        self.assertTrue(checkpoint_rdd.rdd.isCheckpointed())
        delete_local_directory(checkpoint_directory)

    def test_rename_flattened_columns_given_flatten_dataframe_should_return_dataframe_with_correct_column_names(self):
        json = [
            {"test1_test2_id": 1, "test1_test2_value": "one"}]
        df = self.get_test_json_dataframe(json=json)
        actual = rename_flattened_columns(dataframe=df,
                                          expected_column_names={"id": "identifier"}).collect()
        Row = namedtuple("Row", "identifier value")
        expected = [Row(identifier=1, value="one")]
        self.assertEquals(expected, actual)

    def test_union_different_schema_dataframes_given_two_dataframes_with_different_columns_should_return_unioned_dataframe(
            self):
        json_data1 = [{"id": 1, "first": 0.2}]
        df1 = self.get_test_json_dataframe(json=json_data1)
        json_data2 = [{"id": 2, "second": 0}]
        df2 = self.get_test_json_dataframe(json=json_data2)
        actual = union_different_schema_dataframes(dataframe1=df1, dataframe2=df2).collect()
        Row = namedtuple("Row", "id first second")
        expected = [Row(id=1, first=0.2, second=None),
                    Row(id=2, first=None, second=0)]
        self.assertEqual(expected, actual)

    def test_union_different_schema_dataframes_given_two_dataframes_with_different_columns_and_types_should_return_unioned_dataframe(
            self):
        # df1 = self.sparkSession.read.json(os.path.join(my_path, "resources/utils_spark/double_values.json"))
        # df2 = self.sparkSession.read.json(os.path.join(my_path, "resources/utils_spark/boolean_values.json"))
        df1 = self.sparkSession.read.json(os.path.join("resources/utils_spark/double_values.json"))
        df2 = self.sparkSession.read.json(os.path.join("resources/utils_spark/boolean_values.json"))

        actual = union_different_schema_dataframes(dataframe1=df1, dataframe2=df2).collect()

        Row = namedtuple("Row", "id first second")
        expected = [Row(id=1, first=0.2, second=None),
                    Row(id=2, first=None, second=True)]
        self.assertEqual(expected, actual)

    def test_union_different_schema_dataframes_3_dfs(self):
        dfs = [self.sparkSession.read.json(
            os.path.join("resources/utils_spark/test_util_functions_spark_1st.json")),
            self.sparkSession.read.json(
                os.path.join("resources/utils_spark/test_util_functions_spark_2nd.json")),
            self.sparkSession.read.json(
                os.path.join("resources/utils_spark/test_util_functions_spark_3rd.json"))]

        actual = self.hash_dataframe(dataframe=reduce(union_different_schema_dataframes, dfs))
        expected = "5fbaef88248c9656ffb1279ecfbe09143d580dd6664de665b24c59a5cc179a1e"
        self.assertEqual(expected, actual)

    def test_union_different_schema_dataframes_given_two_dataframes_with_different_columns_and_null_values_and_types_should_return_unioned_dataframe(
            self):
        df1 = self.sparkSession.read.json(os.path.join("resources/utils_spark/null_values.json"))
        df2 = self.sparkSession.read.json(os.path.join("resources/utils_spark/boolean_values.json"))
        actual = set(union_different_schema_dataframes_with_null_columns(dataframe1=df1,
                                                                         dataframe2=df2).collect())
        Row = namedtuple("Row", "id second")
        expected = {Row(id=2, second=True), Row(id=3, second=None)}
        self.assertEqual(expected, actual)

    def test_reorder_columns_according_to_table_given_table_and_dataframe_should_return_dataframe_with_correct_order(
            self):
        json = {"a": "test", "b": 3, "c": 0.2}
        df = self.get_test_json_dataframe(json=json)
        test_table = "test_reorder_cols"
        df.select("b", "c", "a").write.format(HIVE_WAREHOUSE_CONNECTOR).mode("overwrite").option("table",
                                                                                                 test_table).save()
        actual = reorder_columns_according_to_table(hive_warehouse_session=self.hive_warehouse_session,
                                                    dataframe=df,
                                                    table=test_table).schema
        expected = self.hive_warehouse_session.table(test_table).schema
        self.assertEqual(expected, actual)

    def test_reorder_columns_according_to_table_given_table_and_dataframe_with_missing_columns_should_return_dataframe_with_correct_order_and_table_schema(
            self):
        json = {"a": "test", "b": 3}
        table_json = {"a": "test", "b": 3, "c": 0.2, "d": "true"}
        df = self.get_test_json_dataframe(json=json)
        test_table = "test_reorder_cols_with_missing"
        self.get_test_json_dataframe(json=table_json).write.format(HIVE_WAREHOUSE_CONNECTOR).mode("overwrite").option(
            "table", test_table).save()

        actual = reorder_columns_according_to_table(hive_warehouse_session=self.hive_warehouse_session,
                                                    dataframe=df,
                                                    table=test_table,
                                                    fail_on_schema=False).schema
        expected = self.hive_warehouse_session.table(test_table).schema
        self.assertEqual(expected, actual)

    def test_get_columns_from_table_missing_from_dataframe_given_dataframe_and_table_should_return_missing_columns_and_repective_type_from_dataframe(
            self):
        json = {"a": "test", "b": 3}
        table_json = {"a": "test", "b": 3, "c": 0.2, "d": "true"}
        df = self.get_test_json_dataframe(json=json)
        test_table = "test"
        self.get_test_json_dataframe(json=table_json).write.format(HIVE_WAREHOUSE_CONNECTOR).mode("append").option(
            "table", test_table).save()

        actual = get_columns_from_table_missing_from_dataframe(dataframe=df,
                                                               hive_warehouse_session=self.hive_warehouse_session,
                                                               table=test_table)
        expected = [('c', DoubleType()), ('d', StringType())]
        self.assertEqual(expected, actual)

    def test_has_column_given_existing_column_should_return_true(self):
        json = {"a": "test", "b": 3}
        df = self.get_test_json_dataframe(json=json)
        actual = has_column(dataframe=df, column="b")
        self.assertTrue(actual)

    def test_has_column_given_nested_existing_column_should_return_true(self):
        json = {"a": "test", "b": 3, "c": {"d": {"e": 1}}}
        df = self.get_test_json_dataframe(json=json)
        actual = has_column(dataframe=df, column="c.d.e")
        self.assertTrue(actual)

    def test_add_timestamp_column_with_date_format(self):
        df, _ = add_timestamp_column(dataframe=self.get_test_json_dataframe(), date_format=True)
        insert_date = "insert_date"
        actual = df.select(insert_date).collect()[0].asDict()[insert_date]
        self.assertTrue(insert_date in df.columns)
        self.assertTrue(datetime.strptime(actual, '%Y-%m-%d %H:%M:%S'))

    def test_join_with_fca_regulated_firms_given_dataframe_should_return_dataframe_with_joined_data(self):
        self.define_table_from_json_file(
            json_path=os.path.join("resources/utils_spark/test_util_functions_spark_fca_solo_dual.json"),
            table="fca_solo_dual")
        df = self.sparkSession.read.json(
            os.path.join("resources/utils_spark/test_util_functions_spark_set_ins_flat.json"))
        field_to_get = "is_dual_solo"
        actual = set(join_with_table(dataframe=df, hive_warehouse_session=self.hive_warehouse_session, sc=self.sc,
                                     left_field_to_join="SttlmIntlrIdLEI",
                                     right_field_to_join="lei",
                                     fields_to_get=[field_to_get],
                                     table="test_db.fca_solo_dual", type_of_join="leftouter",
                                     rename_old_new_columns=["is_dual_solo,is_solo_dual"]).
                     select("is_solo_dual").collect())
        Row = namedtuple("Row", "is_solo_dual")
        expected = {Row(None)}
        self.assertEqual(expected, actual)

    def test_get_dataframe_from_table_given_a_non_existing_table_name_it_should_return_empty_dataframe(self):
        table_name = "non_existing_table"
        database = "testdb"
        df = get_dataframe_from_table(hive_warehouse_session=self.hive_warehouse_session,
                                      database=database,
                                      table=table_name)

        actual = df.count()
        expected = 0
        self.assertEqual(expected, actual)

    def test_has_column_given_nested_non_existing_column_should_return_false(self):
        json = {"a": "test", "b": 3, "c": {"d": {"e": 1}}}
        df = self.get_test_json_dataframe(json=json)
        actual = has_column(dataframe=df, column="c.d.f")
        self.assertFalse(actual)

    def test_is_table_exists_given_an_empty_string_table_name_it_should_return_false(self):
        table_name = ""
        database = ""
        actual = is_table_exists(hive_warehouse_session=self.hive_warehouse_session, database=database,
                                 table=table_name)
        self.assertFalse(actual)

    def test_is_table_exists_given_a_non_existing_table_name_it_should_return_false(self):
        table_name = "non_existing_table_check"
        database = ""
        actual = is_table_exists(hive_warehouse_session=self.hive_warehouse_session, database=database,
                                 table=table_name)
        self.assertFalse(actual)

    def test_is_table_exists_given_an_existing_table_name_it_should_return_true(self):
        table_name = "fx_rates"
        self.define_table_from_json_file(
            json_path=os.path.join("resources/utils_spark/test_util_functions_spark_fx_rates.json"),
            table=table_name)
        database = "test_db"
        actual = is_table_exists(hive_warehouse_session=self.hive_warehouse_session, database=database,
                                 table=table_name)
        self.assertTrue(actual)

    def test_save_as_table_given_dataframe_and_table_name_with_non_existing_database_should_raise_exception(self):
        table = "test_table"
        dataframe = self.get_test_json_dataframe()
        self.assertRaises(Exception, simple_save_as_table, dataframe, table)

    def test_lowercase_columns_given_dataframe_with_columns_with_upper_case_characters_should_return_dataframe_with_lower_case_columns(
            self):
        json = {"ColumnA": "test", "ColumnB": 3, "ColumnC": 2.0}
        df = self.get_test_json_dataframe(json=json)
        actual = set(lowercase_columns(dataframe=df).columns)
        expected = {"columna", "columnb", "columnc"}
        self.assertEquals(expected, actual)

    def test_is_column_null_give_dataframe_with_a_null_column_should_return_true(self):
        df = self.sparkSession.read.json(
            os.path.join("resources/utils_spark/null_column_values.json"))
        actual = is_column_null(dataframe=df, column="third")
        self.assertTrue(actual)

    def test_is_column_null_give_dataframe_with_a_null_column_should_return_false(self):
        df = self.sparkSession.read.json(
            os.path.join("resources/utils_spark/null_column_values.json"))
        actual = is_column_null(dataframe=df, column="id")
        self.assertFalse(actual)

    def test_cast_columns_to_correct_types_given_a_dataframe_columns_and_types_should_cast_those_columns_to_correct_types(
            self):
        json = {"ColumnA": "test", "ColumnB": 3, "ColumnC": 2.0}
        df = self.get_test_json_dataframe(json=json)
        actual = cast_columns_to_correct_types(dataframe=df,
                                               columns=df.columns,
                                               types=[StringType(),
                                                      StringType(),
                                                      StringType()]).schema
        expected = StructType([StructField("ColumnA", StringType(), True),
                               StructField("ColumnB", StringType(), True),
                               StructField("ColumnC", StringType(), True)])

        self.assertEquals(expected, actual)

    def test_concat_column_values_into_one_given_dataframe_with_two_columns_should_create_concatenated_column(self):
        json = {"ColumnA": "test", "ColumnB": 3, "ColumnC": 2.0}
        df = self.get_test_json_dataframe(json=json)
        merged_column_named = "merged"
        actual = concat_column_values_into_one(dataframe=df,
                                               columns=["ColumnA", "ColumnB", "ColumnC"],
                                               merged_column_named=merged_column_named).select(
            merged_column_named).collect()[0].asDict().get(merged_column_named)
        expected = "test,3,2.0"
        self.assertEquals(expected, actual)

    def test_salting_op(self):
        """
        Add additional random data to end of a given column
        """
        data = [
            (0, 'ID0'),
            (1, 'ID0'),
            (2, 'ID1'),
            (3, 'ID1'),
            (4, 'ID1'),
            (5, 'ID2'),
            (6, 'ID3'),
            (7, 'ID0'),
            (8, 'ID1'),
            (9, None)
        ]

        fields = [
            StructField('index', IntegerType()),
            StructField('id', StringType()),
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        op = salt_column(column='id')
        actual = df.withColumn('id', op)

        actual_rows = set([elem.id[0:6] for elem in actual.collect()])
        expected = {'', 'ID2ID2', 'ID3ID3', 'ID1ID1', 'ID0ID0', 'ID0ID0', 'ID1ID1', 'ID1ID1', 'ID1ID1', 'ID0ID0'}

        self.assertEquals(expected, actual_rows)

    def test_salting_op_preserves_string_order(self):
        """
        Adding the salt as a suffix to a string field should mantain global order
        """
        data = [
            (0, 'ID0'),
            (1, 'ID0'),
            (2, 'ID1'),
            (3, 'ID1'),
            (4, 'ID1'),
            (5, 'ID2'),
            (6, 'ID3'),
            (7, 'ID0'),
            (8, 'ID1'),
            (9, None)
        ]

        fields = [
            StructField('index', IntegerType()),
            StructField('id', StringType()),
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        op = salt_column(column='id')
        actual = df.withColumn('id', op).sort('id')

        df_rows = df.collect()
        actual_rows = actual.collect()

        self.assertEqual(len(df_rows), len(actual_rows))
        self.assertEqual(len(set([r['id'] for r in actual_rows])), len(df_rows))

        self.assertListEqual([r['index'] for r in actual_rows], [9, 0, 1, 7, 2, 3, 4, 8, 5, 6])

    def test_random_hex_string(self):
        """
        Create a column with random unique string values
        """
        data = [
            (0, 'Bob'),
            (1, 'Sue'),
            (2, 'Tom')
        ]
        df = self.sparkSession.createDataFrame(data, ['id', 'name'])

        op = add_unique_column()
        actual = df.withColumn('rand', op)

        actual = len(set([elem.rand for elem in actual.collect()]))

        # actual contents are not fixed, so best we can easily do is check the number 
        # of unique elements that were added. 
        expected = 3

        self.assertEquals(expected, actual)

    def test_random_hex_string_with_watermark(self):
        """
        Create random hex strings with a prefix that works as a watermark to
        enable identification of these values
        """
        data = [
            (0, 'Bob'),
            (1, 'Sue'),
            (2, 'Tom')
        ]
        df = self.sparkSession.createDataFrame(data, ['id', 'name'])

        token = '<TOKEN>'
        op = add_unique_column(token=token)
        actual = df.withColumn('rand', op)

        actual = set([elem.rand for elem in actual.collect()])

        assert (all(x.startswith(token) for x in actual))

    def test_random_hex_string_within_a_predicate_context(self):
        """
        Generate a random hex string just when a certain condition is met
        """
        data = [
            (0, 'Bob'),
            (1, 'Sue'),
            (2, None),
            (3, '')
        ]
        df = self.sparkSession.createDataFrame(data, ['id', 'name'])

        token = '<TOKEN>'
        op = F.when(
            F.col('name').isNull() | (F.col('name') == ''), add_unique_column(token=token)
        ).otherwise(
            F.col('name')
        )
        actual = df.withColumn('rand', op)

        actual = set([elem.rand[0:len(token)] for elem in actual.collect()])
        expected = {'Bob', 'Sue', '<TOKEN>'}

        self.assertEquals(expected, actual)

    def test_blank_as_null(self):
        """
        Convert every empty string in column 'x' to 'None'
        """
        data = [
            (0, 'A'),
            (1, ''),
            (2, 'B'),
            (3, None)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'string'])
        string_op = blank_as_null('string')
        actual = self.hash_dataframe(dataframe=df.withColumn('res', string_op))
        expected = "11fd490016927fb2137313be8370f2cc1c56316f503db35be55ae2f1ef17c60d"

        self.assertEquals(expected, actual)

    def test_blank_as_null_with_column_object(self):
        """
        Convert every blank to null of a column which is identified by a pyspark.sqlColumn object
        """
        data = [
            (0, 'A'),
            (1, ''),
            (2, 'B'),
            (3, None)
        ]

        df = self.sparkSession.createDataFrame(data, ['id', 'string'])
        string_op = blank_as_null(F.col('string'))
        actual = self.hash_dataframe(dataframe=df.withColumn('res', string_op))
        expected = "11fd490016927fb2137313be8370f2cc1c56316f503db35be55ae2f1ef17c60d"

        self.assertEquals(expected, actual)

    def test_df_has_columns_valid_single(self):
        """
        Run method and validate that True is returned when checking a valid single column on DataFrame.
        """

        data = [(0, 'Bob', 25)]
        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        columns = ['id']

        actual = df_has_columns(df=df, columns=columns)

        self.assertTrue(actual)

    def test_df_has_columns_valid_multiple(self):
        """
        Run method and validate that True is returned when checking a valid multiple columns on DataFrame.
        """

        data = [(0, 'Bob', 25)]
        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        columns = ['age', 'name']

        actual = df_has_columns(df=df, columns=columns)

        self.assertTrue(actual)

    def test_df_has_columns_invalid(self):
        """
        Run method and validate that False is returned when checking invalid columns on a DataFrame.
        """

        data = [(0, 'Bob', 25)]
        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        columns = ['id', 'io', 'sss']

        actual = df_has_columns(df=df, columns=columns)

        self.assertFalse(actual)

    def test_add_static_column_add_new(self):
        """
        Validate that a static column can be added / updated on a dataframe
        """

        column_name = "boe_execution_timestamp"
        column_value = "2018-01-03 12:00:00"
        nullable_check_column_name = "name"

        actual_fields = [
            StructField('key', IntegerType()),
            StructField('name', StringType()),
            StructField('date', StringType())
        ]
        actual_schema = StructType(actual_fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01'), (1, 'Sue', '2018-01-02')], actual_schema)
        actual = self.hash_dataframe(
            dataframe=add_static_column(dataframe=df,
                                        col_name=column_name,
                                        col_val=column_value,
                                        null_check_column_name=nullable_check_column_name))

        expected = "d2f79a05b582a99fe3f3509f1e76108dc4dafa3e4131c8caa760efd776cd9214"
        self.assertEquals(expected, actual)

    def test_add_static_column_replace(self):
        """
        Validate that a static column can be added / updated on a dataframe
        """

        column_name = "date"
        column_value = "2018-01-03"
        nullable_check_column_name = "name"

        actual_fields = [
            StructField('key', IntegerType()),
            StructField('name', StringType()),
            StructField('date', StringType())
        ]
        actual_schema = StructType(actual_fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01'), (1, 'Sue', '2018-01-02')], actual_schema)
        actual = self.hash_dataframe(dataframe=add_static_column(dataframe=df,
                                                                 col_name=column_name,
                                                                 col_val=column_value,
                                                                 null_check_column_name=nullable_check_column_name))

        expected = "e0e47236d2bef9f9b71c434025c63e6839ed1c6a21731f5e680a1773689d158d"
        self.assertEquals(expected, actual)

    def test_get_spark_sql_data_type_when_given_valid_type(self):
        actual = get_spark_sql_data_type("string")
        expected = StringType()
        self.assertEquals(actual, expected)

    def test_get_spark_sql_data_type_when_given_invalid_type(self):
        self.assertRaises(KeyError, get_spark_sql_data_type, type="car")

    def test_df_schemas_match_valid(self):
        """
        Run method and validate that True is returned when checking DataFrames with equal schemas.
        """

        data = [(0, 'Bob', 25)]

        df1 = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        df2 = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])

        actual = df_schemas_match(df1=df1, df2=df2)

        self.assertTrue(actual, "Expected DataFrames with the same schemas to return True")

    def test_df_schemas_match_invalid_more_cols(self):
        """
        Run method and validate that False is returned when checking DataFrames with different schemas.
        """

        data1 = [(0, 'Bob', 25)]
        data2 = [(0, 'Bob')]

        df1 = self.sparkSession.createDataFrame(data1, schema=['id', 'name', 'age'])
        df2 = self.sparkSession.createDataFrame(data2, schema=['id', 'name'])

        actual_more = df_schemas_match(df1=df1, df2=df2)

        self.assertFalse(
            actual_more,
            "Expected DataFrames with different schemas to return False - df1 schema has more columns")

    def test_df_schemas_match_invalid_less_cols(self):
        """
        Run method and validate that False is returned when checking DataFrames with different schemas.
        """

        data1 = [(0, 'Bob', 25)]
        data2 = [(0, 'Bob', 25, '1990-01-01')]

        df1 = self.sparkSession.createDataFrame(data1, schema=['id', 'name', 'age'])
        df2 = self.sparkSession.createDataFrame(data2, schema=['id', 'name', 'age', 'dob'])

        actual_less = df_schemas_match(df1=df1, df2=df2)

        self.assertFalse(
            actual_less,
            "Expected DataFrames with different schemas to return False - df1 schema has less columns")

    def test_df_schemas_match_invalid_different_schemas(self):
        """
        Run method and validate that False is returned when checking DataFrames with different schemas.
        """

        data1 = [(0, 'Bob', 25)]
        data2 = [(0, 'Bob', '1990-01-01')]

        df1 = self.sparkSession.createDataFrame(data1, schema=['id', 'name', 'age'])
        df2 = self.sparkSession.createDataFrame(data2, schema=['id', 'name', 'dob'])

        actual_diff = df_schemas_match(df1=df1, df2=df2)

        self.assertFalse(
            actual_diff,
            "Expected DataFrames with different schemas to return False - Different schemas")

    def test_mapping_structure_is_valid_when_invalid_simple(self):
        """
        Validate that for none and empty inputs for mapping False is returned.
        """

        actual_none = mapping_structure_is_valid(mapping=None)
        actual_empty = mapping_structure_is_valid(mapping=[{}])

        self.assertFalse(actual_none, "Expected False for None input")
        self.assertFalse(actual_empty, "Expected False for empty input")

    def test_mapping_structure_is_valid_when_invalid_structure(self):
        """
        Validate that for invalid mapping structure False is returned.
        """

        mapping_invalid_label = [{'source': ['b'], 'target': 'x', 'data_type': 'Int', 'inv': True}]
        mapping_extra_label = [{'source': ['b'], 'target': 'x', 'data_type': 'Int', 'is_nullable': True, 'inv': True}]
        mapping_missing_label = [{'source': ['b'], 'target': 'x', 'data_type': 'Int'}]

        actual_invalid = mapping_structure_is_valid(mapping=mapping_invalid_label)
        actual_extra = mapping_structure_is_valid(mapping=mapping_extra_label)
        actual_missing = mapping_structure_is_valid(mapping=mapping_missing_label)

        self.assertFalse(actual_invalid, "Expected False for input mapping with an invalid label")
        self.assertFalse(actual_extra, "Expected False for input mapping with extra labels")
        self.assertFalse(actual_missing, "Expected False for input mapping with missing labels")

    def test_mapping_structure_is_valid_when_invalid_source(self):
        """
        Validate that for invalid source values False is returned.
        """

        mapping_none = [{'source': None, 'target': 'a', 'data_type': 'Int', 'is_nullable': True}]
        mapping_not_list = [{'source': 'b', 'target': 'a', 'data_type': 'Int', 'is_nullable': True}]

        actual_none = mapping_structure_is_valid(mapping=mapping_none)
        actual_not_list = mapping_structure_is_valid(mapping=mapping_not_list)

        self.assertFalse(actual_none, "Expected False for source None value")
        self.assertFalse(actual_not_list, "Expected False for source non list value")

    def test_mapping_structure_is_valid_when_invalid_target(self):
        """
        Validate that for invalid target values False is returned.
        """

        mapping_none = [{'source': ['b'], 'target': None, 'data_type': 'Int', 'is_nullable': True}]
        mapping_empty = [{'source': ['b'], 'target': '', 'data_type': 'Int', 'is_nullable': True}]

        actual_none = mapping_structure_is_valid(mapping=mapping_none)
        actual_empty = mapping_structure_is_valid(mapping=mapping_empty)

        self.assertFalse(actual_none, "Expected False for target None value")
        self.assertFalse(actual_empty, "Expected False for target empty value")

    def test_mapping_structure_is_valid_when_invalid_data_type(self):
        """
        Validate that for invalid data type values False is returned.
        """

        mapping_none = [{'source': ['b'], 'target': 'x', 'data_type': None, 'is_nullable': True}]
        mapping_empty = [{'source': ['b'], 'target': 'x', 'data_type': '', 'is_nullable': True}]
        mapping_invalid = [{'source': ['b'], 'target': 'x', 'data_type': 'Int', 'is_nullable': True}]

        actual_none = mapping_structure_is_valid(mapping=mapping_none)
        actual_empty = mapping_structure_is_valid(mapping=mapping_empty)
        actual_invalid = mapping_structure_is_valid(mapping=mapping_invalid)

        self.assertFalse(actual_none, "Expected False for data type None value")
        self.assertFalse(actual_empty, "Expected False for data type empty value")
        self.assertFalse(actual_invalid, "Expected False for data type invalid value")

    def test_mapping_structure_is_valid_when_invalid_is_nullable(self):
        """
        Validate that for invalid is nullable values False is returned.
        """

        mapping_none = [{'source': ['b'], 'target': 'x', 'data_type': 'Integer', 'is_nullable': None}]
        mapping_invalid = [{'source': ['b'], 'target': 'x', 'data_type': 'Integer', 'is_nullable': 'True'}]

        actual_none = mapping_structure_is_valid(mapping=mapping_none)
        actual_invalid = mapping_structure_is_valid(mapping=mapping_invalid)

        self.assertFalse(actual_none, "Expected False for is nullable None value")
        self.assertFalse(actual_invalid, "Expected False for is nullable invalid value")

    def test_mapping_structure_is_valid_when_valid(self):
        """
        Validate that for a valid mapping structure True is returned.
        """

        mapping = [
            {
                'source': ['b'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['a', 'c'],
                'target': 'y',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': [],
                'target': 'z',
                'data_type': 'Timestamp',
                'is_nullable': False
            }
        ]

        actual = mapping_structure_is_valid(mapping=mapping)

        self.assertTrue(actual, "Expected True for valid input")

    def test_mapping_sources_exist_in_dataframe_when_invalid_no_match(self):
        """
        Validate that when source columns in mappings don't exist in target Data Frame, False is returned
        """

        mapping = [
            {
                'source': ['error'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        actual = mapping_sources_exist_in_dataframe(df=df, mapping=mapping)

        self.assertFalse(actual, "Expected False when mapping column does not exist in target DataFrame - no match")

    def test_mapping_sources_exist_in_dataframe_when_invalid_partial_match(self):
        """
        Validate that when source columns in mappings don't exist in target Data Frame, False is returned
        """

        mapping = [
            {
                'source': ['id'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['error'],
                'target': 'y',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        actual = mapping_sources_exist_in_dataframe(df=df, mapping=mapping)

        self.assertFalse(actual, "Expected False when mapping column does not exist in target DataFrame - partial")

    def test_mapping_sources_exist_in_dataframe_when_valid_same_order(self):
        """
        Validate that when source columns in mappings exist in the same order target Data Frame, True is returned
        """

        mapping = [
            {
                'source': ['id'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'y',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'z',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        actual = mapping_sources_exist_in_dataframe(df=df, mapping=mapping)

        self.assertTrue(actual, "Expected True when mapping column matches with target Data Frame - same order")

    def test_mapping_sources_exist_in_dataframe_when_valid_different_order(self):
        """
        Validate that when source columns in mappings exist in the different order target Data Frame, True is returned
        """

        mapping = [
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['id'],
                'target': 'y',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'z',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])
        actual = mapping_sources_exist_in_dataframe(df=df, mapping=mapping)

        self.assertTrue(actual, "Expected True when mapping column matches with target Data Frame - different order")

    def test_private_validate_mapping_input_duplicates_invalid_target(self):
        """
        Validate that if mappings has duplicates on target, False is returned
        """

        mapping = [
            {
                'source': ['id'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        actual = mapping_inputs_unique(mapping=mapping)

        self.assertFalse(actual, "Expected False when target key has duplicate values.")

    def test_private_validate_mapping_input_duplicates_invalid_source(self):
        """
        Validate that if mappings has duplicates on source, False is returned
        """

        mapping = [
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'y',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        actual = mapping_inputs_unique(mapping=mapping)

        self.assertFalse(actual, "Expected False when source key has duplicate values.")

    def test_private_validate_mapping_input_duplicates_invalid_both_source_target(self):
        """
        Validate that if mappings has duplicates on source and target, False is returned
        """

        mapping = [
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        actual = mapping_inputs_unique(mapping=mapping)

        self.assertFalse(actual, "Expected False when source and target key have duplicate values.")

    def test_private_validate_mapping_input_duplicates_valid(self):
        """
        Validate that if mappings has no duplicates on source and target, True is returned
        """

        mapping = [
            {
                'source': ['age'],
                'target': 'x',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['id'],
                'target': 'y',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        actual = mapping_inputs_unique(mapping=mapping)

        self.assertTrue(actual, "Expected True when source and target key don't have duplicate values.")

    def test_strftime_simple(self):
        test_df = self.sparkSession.createDataFrame([('2018-01-01',), ('2018-02-03',)], ['date'])
        expected = self.sparkSession.createDataFrame([('2018/01/01',), ('2018/02/03',)], ['date'])
        test_op = strftime(inputcol='date', inputformat='yyyy-MM-dd', outputformat='yyyy/MM/dd')
        actual = test_df.withColumn('date', test_op)
        self.assertDataFrameEqual(actual, expected)

    def test_strftime_case_1(self):
        """
        Convert from a dateformat 'yyyy-MM-dd' to 'yyyy/MM/dd'
        """
        data = [
            ('2018-01-01',),
            ('2018-02-03',),
            ('2018-04-01',),
            ('2018-04-03',),
            ('2018-05-01',)
        ]

        schema = StructType([StructField('date_str', StringType())])
        df = self.sparkSession.createDataFrame(data, schema)

        date_op = strftime(inputcol='date_str', inputformat='yyyy-MM-dd', outputformat='yyyy/MM/dd')
        res = df.withColumn('date', date_op)

        data = [
            ('2018-01-01', '2018/01/01',),
            ('2018-02-03', '2018/02/03',),
            ('2018-04-01', '2018/04/01',),
            ('2018-04-03', '2018/04/03',),
            ('2018-05-01', '2018/05/01',)
        ]

        schema = StructType([StructField('date_str', StringType()), StructField('date', StringType())])
        expected = self.sparkSession.createDataFrame(data, schema)

        self.assertDataFrameEqual(res, expected)

    def test_strftime_case_2(self):
        """
        Convert from a dateformat 'yyyy-MM-dd' to 'dd/MM/yyyy'
        """
        data = [
            ('2018-01-01',),
            ('2018-02-03',),
            ('2018-04-01',),
            ('2018-04-03',),
            ('2018-05-01',)
        ]

        schema = StructType([StructField('date_str', StringType())])
        df = self.sparkSession.createDataFrame(data, schema)

        date_op = strftime(inputcol='date_str', inputformat='yyyy-MM-dd', outputformat='dd/MM/yyyy')
        res = df.withColumn('date', date_op)

        data = [
            ('2018-01-01', '01/01/2018',),
            ('2018-02-03', '03/02/2018',),
            ('2018-04-01', '01/04/2018',),
            ('2018-04-03', '03/04/2018',),
            ('2018-05-01', '01/05/2018',)
        ]

        schema = StructType([StructField('date_str', StringType()), StructField('date', StringType())])
        expected = self.sparkSession.createDataFrame(data, schema)

        self.assertDataFrameEqual(res, expected)

    def test_strftime_case_3(self):
        """
        Convert from a dateformat "'yyyy-MM-dd'T'HH:mm:ss'Z'" (ISO 8601) to 'yyyy-MM-dd HH:mm:ss'
        """
        data = [
            ('2018-07-11T13:03:05Z',),
            ('2018-08-11T13:03:05Z',)
        ]

        schema = StructType([StructField('date_str', StringType())])
        df = self.sparkSession.createDataFrame(data, schema)

        date_op = strftime(inputcol='date_str', inputformat="yyyy-MM-dd'T'HH:mm:ss'Z'",
                           outputformat='yyyy-MM-dd HH:mm:ss')
        res = df.withColumn('date', date_op)

        data = [
            ('2018-07-11T13:03:05Z', '2018-07-11 13:03:05'),
            ('2018-08-11T13:03:05Z', '2018-08-11 13:03:05')
        ]

        schema = StructType([StructField('date_str', StringType()), StructField('date', StringType())])
        expected = self.sparkSession.createDataFrame(data, schema)

        self.assertDataFrameEqual(res, expected)

    def test_strftime_corner_cases(self):
        """
        strftime handles correctly the values [None, '']
        """
        data = [
            ('2018-07-11T13:03:05Z',),
            ('2018-08-11T13:03:05Z',),
            ('',),
            (None,)
        ]

        schema = StructType([StructField('date_str', StringType())])
        df = self.sparkSession.createDataFrame(data, schema)

        date_op = strftime(inputcol='date_str', inputformat="yyyy-MM-dd'T'HH:mm:ss'Z'",
                           outputformat='yyyy-MM-dd HH:mm:ss')
        res = df.withColumn('date', date_op)

        data = [
            ('2018-07-11T13:03:05Z', '2018-07-11 13:03:05'),
            ('2018-08-11T13:03:05Z', '2018-08-11 13:03:05'),
            ('', None),
            (None, None)
        ]

        schema = StructType([StructField('date_str', StringType()), StructField('date', StringType())])
        expected = self.sparkSession.createDataFrame(data, schema)

        self.assertDataFrameEqual(res, expected)

    def test_bedrock_date_format_to_iso(self):
        import datetime
        data = [
            ("2017-02-08 12:00:26.000424 +08:00",),
            ("2017-02-08 12:00:26.000424 -08:00",),
            ("2017-02-08 12:00:26.000424 +00:00",),
            ("2017-02-08 12:00:26.000424 -00:00",),
            ("2017-02-08 04:00:26.000424 +08:00",),
            ('',),
            (None,)
        ]

        schema = StructType([StructField('date', StringType())])
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ("2017-02-08 12:00:26.000424 +08:00", datetime.datetime(2017, 2, 8, 4, 0, 26)),
            ("2017-02-08 12:00:26.000424 -08:00", datetime.datetime(2017, 2, 8, 20, 0, 26)),
            ("2017-02-08 12:00:26.000424 +00:00", datetime.datetime(2017, 2, 8, 12, 0, 26)),
            ("2017-02-08 12:00:26.000424 -00:00", datetime.datetime(2017, 2, 8, 12, 0, 26)),
            ("2017-02-08 04:00:26.000424 +08:00", datetime.datetime(2017, 2, 7, 20, 0, 26)),
            ('', None),
            (None, None)
        ]

        schema = StructType([StructField('date', StringType()), StructField('new_date', TimestampType())])
        expected = self.sparkSession.createDataFrame(expected_data, schema)

        op = convert_bedrock_date_to_iso(df, 'date')
        actual = df.withColumn('new_date', op)

        self.assertDataFrameEqual(actual, expected)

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
        df = self.sparkSession.createDataFrame(data, schema)

        actual = move_spark_columns_to_first_place(df, ['rule_id'])

        expected_schema = StructType([
            StructField("rule_id", StringType(), False),
            StructField("ruleset_name", StringType(), False),
            StructField("ruleset_datetime", StringType(), False)
        ])

        expected_data = [
            ('1', 'rules_1_short_V1', '2020-01-01'),
            ('2', 'rules_1_short_V1', '2020-01-01')
        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)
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
        df = self.sparkSession.createDataFrame(data, schema)

        actual = move_spark_columns_to_first_place(df, ['rule_id', 'rule_description'])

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
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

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
        df = self.sparkSession.createDataFrame(data, schema)

        self.assertTrue(dataframe_column_has_value(df, 'ruleset_name', 'rules_1_short_V1'))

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
        df = self.sparkSession.createDataFrame(data, schema)
        self.assertFalse(dataframe_column_has_value(df, 'ruleset_name', 'non_existant_rules'))

    def test_get_columns_from_table_missing_from_dataframe(self):
        database = "spark_db"
        tmp_table = 'tmp_table'
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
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
        self.hive_warehouse_session.executeUpdate(sql)
        data = [('wbv1', "tg_db1")]

        schema = StructType([
            StructField("column_1", StringType(), False),
            StructField("column_2", StringType(), False),
        ])
        df = self.sparkSession.createDataFrame(data, schema)

        actual = get_columns_from_table_missing_from_dataframe(hive_warehouse_session=self.hive_warehouse_session,
                                                               table=tmp_table, dataframe=df)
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

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)

        df = self.sparkSession.createDataFrame(data, schema)
        actual_df = add_column_with_regex(df=df,
                                          column_name='submission_date',
                                          value='filename',
                                          regex='(\\d{4}-\\d{2}-\\d{2}T\\d{2}\\d{2}\\d{2})')

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_cast_dataframe_columns(self):
        df = self.sparkSession.createDataFrame([('a', '2020-01-01', '1')], ['col1', 'col2', 'col3'])
        actual_df = cast_columns(df, ['col2,date', 'col3,integer'])

        expected = StructType([
            StructField('col1', StringType()),
            StructField('col2', DateType()),
            StructField('col3', IntegerType())
        ])

        self.assertEquals(actual_df.schema, expected)

    def test_cast_dataframe_columns_when_a_column_does_not_exist_should_filter_it(self):
        df = self.sparkSession.createDataFrame([('a', '2020-01-01', '1')], ['col1', 'col2', 'col3'])
        actual_df = cast_columns(df, ['col2,date', 'col3,integer', 'col4,decimal'])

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
        df = self.sparkSession.createDataFrame(data, ['col1', 'col2', 'col3'])
        self.assertFalse(is_column_null(df, 'col2'))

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

        df = self.sparkSession.createDataFrame(data, schema)

        self.assertTrue(is_column_null(df, 'col2'))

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

        df1 = self.sparkSession.createDataFrame(data, schema)

        data_1 = [
            ('value1', 'row1', '1')
        ]
        fields_1 = [
            StructField('col4', StringType()),
            StructField('col5', StringType()),
            StructField('col6', StringType())
        ]
        schema_1 = StructType(fields_1)

        df2 = self.sparkSession.createDataFrame(data_1, schema_1)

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

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual = add_columns_from_other_dataframe(df1, df2, ['col4'])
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

        df1 = self.sparkSession.createDataFrame(data, schema)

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

        df2 = self.sparkSession.createDataFrame(data_1, schema_1)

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

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual = add_columns_from_other_dataframe(df1, df2, ['col4', 'col5'])

        self.assertDataFrameEqual(expected_df, actual)

    def test_check_if_dataframe_is_non_empty(self):
        data = [
            ('a', '2020-01-01', '1'),
            ('a', None, '1')
        ]
        empty_dataset = []

        df = self.sparkSession.createDataFrame(data, ['col1', 'col2', 'col3'])
        df_empty = self.sparkSession.createDataFrame(empty_dataset, StructType([StructField('col1', StringType())]))

        self.assertFalse(is_dataframe_non_empty(df_empty))
        self.assertTrue(is_dataframe_non_empty(df))

    def test_compare_record_count_of_two_dataframes_match(self):
        table_1 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                    'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        table_2 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                    'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        fields = [
            StructField('DEFAULTFUND', StringType()),
            StructField('CLEARINGSERVICE', StringType()),
            StructField('CLEARINGMEMBER_LEI', StringType()),
            StructField('EDM_CLEARINGMEMBER_FULL_NAME', StringType()),
            StructField('EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME', StringType()),
            StructField('ACCOUNT_TYPE', StringType()),
            StructField('OTHERACCOUNT_TYPE', StringType()),
            StructField('ACCOUNT_ID', StringType()),
            StructField('FILE_NAME', StringType())
        ]

        schema = StructType(fields)
        df1 = self.sparkSession.createDataFrame(table_1, schema)
        df2 = self.sparkSession.createDataFrame(table_2, schema)

        expected_result = True
        actual_result = compare_row_count(df1, df2)

        self.assertEqual(expected_result, actual_result)

    def test_compare_record_count_of_two_dataframes_mismatch(self):
        table_1 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                    'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')]
        table_2 = [('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                    'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2'),
                   ('defaultfund', 'clearingservice', 'clearingmember_lei', 'edm_clearingmember_full_name',
                    'edm_clearingmember_ultimateparent_full_name', 'account_type', 'other_account_type',
                    '5555555', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2')
                   ]
        fields = [
            StructField('DEFAULTFUND', StringType()),
            StructField('CLEARINGSERVICE', StringType()),
            StructField('CLEARINGMEMBER_LEI', StringType()),
            StructField('EDM_CLEARINGMEMBER_FULL_NAME', StringType()),
            StructField('EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME', StringType()),
            StructField('ACCOUNT_TYPE', StringType()),
            StructField('OTHERACCOUNT_TYPE', StringType()),
            StructField('ACCOUNT_ID', StringType()),
            StructField('FILE_NAME', StringType())
        ]

        schema = StructType(fields)
        df1 = self.sparkSession.createDataFrame(table_1, schema)
        df2 = self.sparkSession.createDataFrame(table_2, schema)

        expected_result = False
        actual_result = compare_row_count(df1, df2)

        self.assertEqual(expected_result, actual_result)


if __name__ == "main":
    unittest.main
