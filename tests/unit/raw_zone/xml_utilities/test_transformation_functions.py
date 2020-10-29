import os
from pyspark import SparkContext, SparkConf, SQLContext
from pyspark.sql import SparkSession
from pyspark_llap import HiveWarehouseSession

from app.raw_zone.xml_utilities.transformation_functions import add_rowtag_options, flatten_dataframe, \
    set_xml_databrick_jar_dependency, get_xml_dataframe_reader
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

my_path = os.path.abspath(os.path.dirname(__file__))
local_file = "file:///"


class TestTransformationFunctions(EtlFrameworkSparkTestCase):

    @classmethod
    def setUpClass(cls):
        set_xml_databrick_jar_dependency()
        sparkSession = (
            SparkSession.builder
                .appName("TestEtlFramework")
                .master("local")
                .config("hive.exec.dynamic.partition", "true")
                .config("hive.exec.dynamic.partition.mode", "nonstrict")
                .config("spark.sql.orc.impl", "native")
                .config("spark.sql.hive.convertMetastoreOrc", "true")
                .config("spark.sql.hive.llap", "true")
                .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.sparkSession = sparkSession

        cls.sc = cls.sparkSession.sparkContext

        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")

        cls.sql_context = SQLContext(cls.sc)
        cls.xml_df_reader = get_xml_dataframe_reader(cls.sql_context)
        cls.sc.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()

    def read_xml_to_dataframe(self, xml, root="root"):
        #path = local_file + os.path.join(my_path, xml)
        path = os.path.join(xml)
        return self.xml_df_reader.option("rowTag", root).load(path)

    def get_test_json_dataframe(self, json={"string": "string3", "int": 3, "array": [3, 6, 9],
                                            "dict": {"key": "value3", "extra_key": "extra_value3"}}):
        rdd = self.sc.parallelize([json])
        return self.sql_context.read.json(rdd)

    def test_add_rowtag_options(self):
        #path = local_file + os.path.join(my_path, "resources/test_transformation_functions/test.xml")
        path = os.path.join("resources/test_transformation_functions/test.xml")
        dfr = add_rowtag_options(self.sql_context.read.format("com.databricks.spark.xml"),
                                 ["root", "level1", "level2"])
        df = dfr.load(path)
        actual = set(df.columns)
        expected = set(["test_tag1", "test_tag2"])
        self.assertEqual(expected, actual)

    def test_xml_with_no_tags_empty(self):
        def f(xml_file):
            self.sql_context.read.format("com.databricks.spark.xml").option("rowTag", "root").load(xml_file)

        xml_file = local_file + os.path.join(my_path,
                                             "resources/test_transformation_functions/test_util_functions_spark_with_no_tags.xml")
        self.assertRaises(Exception, f, xml_file)

    def test_xml_with_no_root(self):
        def f(xml_file):
            self.sql_context.read.format("com.databricks.spark.xml").option("rowTag", "root").load(xml_file)

        xml_file = local_file + os.path.join(my_path,
                                             "resources/test_transformation_functions/test_util_functions_spark_with_no_root.xml")
        self.assertRaises(Exception, f, xml_file)

    def test_xml_empty(self):
        df = self.read_xml_to_dataframe("resources/test_transformation_functions/test_util_functions_spark_empty.xml")
        actual = self.hash_dataframe(dataframe=df)
        expected = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        self.assertEqual(expected, actual)

    def test_xml_with_one_tag(self):
        df = self.read_xml_to_dataframe("resources/test_transformation_functions/test_util_functions_spark_xml_with_one_tag.xml")
        actual = self.hash_dataframe(dataframe=df)
        expected = "a85fc5cdf482a30957fe83396ecc1e5ac1766458e3b2a5fda9a2b42d2f0d9c08"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe(self):
        df = flatten_dataframe(self.get_test_json_dataframe(), column_char="_")
        new_columns = ["dict_extra_key", "dict_key"]
        actual = set(new_columns).issubset(df.columns)
        self.assertTrue(actual)

    def test_flatten_dataframe_with_default_column_char(self):
        df = flatten_dataframe(self.get_test_json_dataframe(), column_char="")
        new_columns = ["dictextra_key", "dictkey"]
        actual = set(new_columns).issubset(df.columns)
        self.assertTrue(actual)

    def test_flatten_dataframe_with_default_column_char_and_three_layers(self):
        json = {"string": "string3", "int": 3, "array": [3, 6, 9],
                "dict": {"key": "value3", "extra_key": "extra_value3",
                         "nested_dict": {"key": "value5", "extra_key": "extra_value5"}}}
        test_df = self.get_test_json_dataframe(json=json)
        df = flatten_dataframe(test_df, column_char="")
        actual = set(df.columns)
        expected = set(
            ["dictextra_key", "dictkey", "string", "int", "array", "dictnested_dictkey", "dictnested_dictextra_key"])
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_with_array(self):
        df = self.read_xml_to_dataframe("resources/test_transformation_functions/test_util_functions_spark_xml_with_inner_tag.xml")
        flattened_df = flatten_dataframe(df, column_char="")
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "bf72829beb0862b2fdf371e52ee7c968eadbc41845239edfea25bc86cba0ade5"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_xml_with_same_tags_inside_another(self):
        df = self.read_xml_to_dataframe(
            "resources/test_transformation_functions/test_util_functions_spark_xml_with_same_tags_inside_another.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "3c8c7e080a81e98b6abcda4feb913df3d1a6b4c8cdac90542f92c08d2cc3feeb"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_same_tags_and_another(self):
        df = self.read_xml_to_dataframe(
            "resources/test_transformation_functions/test_util_functions_spark_xml_with_same_tags_and_another.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "93b403d79d92aeb00ec4d02869fc5788917b9bc91c504c9d6306515854f9b94c"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_xml_with_same_tags_inside_another2(self):
        df = self.read_xml_to_dataframe(
            "resources/test_transformation_functions/test_util_functions_spark_xml_with_same_tags_inside_another2.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "5222645fc7ee065a8e2decc7b8ad6800c4a62216b5f72b7560c1d0174bce9598"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_more_than_one_tag2(self):
        df = self.read_xml_to_dataframe(
            "resources/test_transformation_functions/test_util_functions_spark_xml_with_more_than_one_tag2.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "dd0dbfb77b759ff1e667541ca161891d1a99716c05633cd2cfbb7a272dceb92d"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_column_to_exclude_should_return_dataframe(self):
        df = self.read_xml_to_dataframe(
            xml="resources/test_transformation_functions/test_util_functions_spark_xml_with_column_to_exclude.xml")
        flattened_df = flatten_dataframe(df, columns_to_exclude=["level2"])
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "5f7a7a479849f450b33372500c11887572da02c2181c9d2f63a4caba2aebee48"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_column_to_exclude_should_not_explode_that_column(self):
        df = self.read_xml_to_dataframe(
            xml="resources/test_transformation_functions/test_util_functions_spark_xml_with_column_to_exclude2.xml")
        flattened_df = flatten_dataframe(df, columns_to_exclude=["test1"])
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "5eab31ee354b4172d32a0533bdc0c20f71e6181dbc31d1a929be7caed235c8d2"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_simple_array(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_xml_with_simple_array.xml")
        flattened_df = flatten_dataframe(df, columns_to_exclude=["test1"])
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "3b2589cc666cdeb9c865a0ce7dcda48dbd7f2c05375c8916cfdffaa04802f56a"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_inner_array(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_xml_with_inner_array.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "5c9d65ccebe9b45d4471b1f715ac43d2875691019f857080d7b5336d0bdfc907"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_with_inner_array_attribute(self):
        df = self.read_xml_to_dataframe(
            xml="resources/test_transformation_functions/test_util_functions_spark_xml_with_inner_array_attribute.xml")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "66534f0cde07dcb9c9bed9b404e643192e4463a1744f51691574c90ee32ff321"
        self.assertEquals(expected, actual)

    def test_flatten_dataframe_for_rep001(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_REP001.xml",
                                        root="REP001-CloseLinksReport")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(flattened_df)
        expected = "28ada55b8fca40c6216126bc636623bf1e61b3157f3c64b2f28a67d9163e7680"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_rep005(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_REP005.xml",
                                        root="REP005-HighEarners")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(flattened_df)
        expected = "95273ffa543c3787871ce45c2d18e163cec967a6cc13aa454338ae8960cc4f41"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_csdr(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_CSDR.xml", root="Document")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(flattened_df)
        expected = "1dcacebd876321e4e3a9360c47a996b1ec14d8a86d3a1aa799e9b40cdc849d7a"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_iso_currencies_2_lines(self):
        df = self.read_xml_to_dataframe(
            xml="resources/test_transformation_functions/test_util_functions_spark_iso_currencies_2_lines.xml",
            root="ISO_4217")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "83c8d685f919ca509d4737ff69c079337a084016c10b8df85f05dab026755d87"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_iso_currencies(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_iso_currencies.xml",
                                        root="ISO_4217")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "e3d7436c2aece17c4193370249d508ac910b5af376777cb474da21ae94777084"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_mci(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_mci.xml", root="dataroot")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(flattened_df)
        expected = "58aff79f56f3e9476adda36e46f2ecd5cca681df7ed5f3795c567ebaf317a9c6"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_lei_simple(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_lei_simple.xml",
                                        root="lei:LEIData")
        flattened_df = flatten_dataframe(df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "bdb7abd10a147c38cdd7001e6cc6b7bd2852a53a0bdab2afb82289db59e8339f"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_lmec(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_lmec.xml",
                                        root="n1:CCPMessage")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "ed767d3ad516c46dff670e1a33a4201894655749bdb155c108f454404590380e"
        self.assertEqual(expected, actual)

    def test_flatten_dataframe_for_cmece(self):
        df = self.read_xml_to_dataframe(xml="resources/test_transformation_functions/test_util_functions_spark_cmece.xml",
                                        root="n1:CCPMessage")
        flattened_df = flatten_dataframe(nested_dataframe=df)
        actual = self.hash_dataframe(dataframe=flattened_df)
        expected = "c3afa4c69af0b1d5997bb1dd17c895fc8a1bd149ba793094ccfdb0bcbb619cc6"
        self.assertEqual(expected, actual)

