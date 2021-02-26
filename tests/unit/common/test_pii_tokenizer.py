import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import rand
from pyspark_llap import HiveWarehouseSession

from etl_framework.common.utils.pii_tokenizer import tokenize_dataframe_columns, dataframe_lookup, \
    dataframe_drop_pii_columns, tokenize_pii
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars


class TestTokenizePii(EtlFrameworkSparkTestCase):
    @classmethod
    def setUpClass(cls):
        define_extra_jars()
        sparkSession = (
            SparkSession.builder
                .appName("TestEtlFramework")
                .master("local")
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

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()

    def json_dataframe(self, json={"string": "string3", "int": 3, "array": [3, 6, 9],
                                   "dict": {"key": "value3", "extra_key": "extra_value3"}}):
        rdd = self.sc.parallelize([json])
        return self.sparkSession.read.json(rdd)

    def test_dataframe_with_tokenized_columns_simple_empty(self):
        """
        +---------+--------------------+---+-------+
        |    array|                dict|int| string|
        +---------+--------------------+---+-------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|
        +---------+--------------------+---+-------+
        """
        actual = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=[], salt=0))
        expected = "45ed6fc12e585317d817615bde5f305f6d48f3d2570ec959f8a2da6bda3aff2e"
        self.assertEqual(expected, actual)

    def test_dataframe_with_tokenized_columns_wrong_column(self):
        """
        +---------+--------------------+---+-------+
        |    array|                dict|int| string|
        +---------+--------------------+---+-------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|
        +---------+--------------------+---+-------+
        """
        cols_to_tokenize = [("bla", "bla_bla")]
        actual = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=0))
        expected = "45ed6fc12e585317d817615bde5f305f6d48f3d2570ec959f8a2da6bda3aff2e"
        self.assertEqual(expected, actual)

    def test_dataframe_with_tokenized_columns_1(self):
        """
        +---------+--------------------+---+-------+--------------------+
        |    array|                dict|int| string|    string_tokenized|
        +---------+--------------------+---+-------+--------------------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|ea0d6ecd6fa692c66...|
        +---------+--------------------+---+-------+--------------------+
        """
        cols_to_tokenize = [("string", "string_tokenized")]
        actual = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=0))
        expected = "ff7f1cb148aae4407b01b8fb310c7c2c207781a4c06400e248461f7b50eb1300"
        self.assertEqual(expected, actual)

    def test_dataframe_with_tokenized_columns_2(self):
        """
        +---------+--------------------+---+-------+--------------------+--------------------+
        |    array|                dict|int| string|     array_tokenized|    string_tokenized|
        +---------+--------------------+---+-------+--------------------+--------------------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|0f28f77ddea4bf55b...|ea0d6ecd6fa692c66...|
        +---------+--------------------+---+-------+--------------------+--------------------+
        """
        cols_to_tokenize = [("string", "string_tokenized"), ("array", "array_tokenized")]
        actual = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=0))
        expected = "c2c9409c38a074f2fc65eab4a6c3b2bc287302be38b6eba99872e81b7e38799d"
        self.assertEqual(expected, actual)

    def test_dataframe_with_tokenized_columns_salted_1(self):
        """
        +---------+--------------------+---+-------+
        |    array|                dict|int| string|
        +---------+--------------------+---+-------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|
        +---------+--------------------+---+-------+
        """
        actual = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=[], salt=rand(int(time.time()))))

        expected = "45ed6fc12e585317d817615bde5f305f6d48f3d2570ec959f8a2da6bda3aff2e"
        self.assertEqual(expected, actual)

    def test_dataframe_with_tokenized_columns_salted_2(self):
        first_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=[], salt=rand(int(time.time()))))
        second_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=[], salt=rand(int(time.time()))))
        self.assertEqual(first_run, second_run)

    def test_dataframe_with_tokenized_columns_salted_3(self):
        cols_to_tokenize = [("string", "string_tokenized")]
        first_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=rand(int(time.time()))))
        time.sleep(1)
        second_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=rand(int(time.time()))))
        self.assertNotEqual(first_run, second_run)

    def test_dataframe_with_tokenized_columns_salted_4(self):
        cols_to_tokenize = [("string", "string_tokenized")]
        first_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=rand(int(time.time()))))
        time.sleep(1)
        second_run = self.hash_dataframe(
            tokenize_dataframe_columns(dataframe=self.json_dataframe(),
                                       cols_to_tokenize=cols_to_tokenize, salt=rand(int(time.time()))))
        self.assertNotEqual(first_run, second_run)

    def test_dataframe_lookup_empty(self):
        """
        +---+
        |key|
        +---+
        +---+
        """
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session,
                             dataframe=self.json_dataframe(),
                             cols_to_tokenize=[]))
        expected = "1d141e83b429d853355c0c8e56bd8400f0be9e4e9f8b68d2da4f5b01a5f23427"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_0(self):
        cols_to_tokenize = [("string", "string_tokenized")]
        self.assertRaises(TypeError, dataframe_lookup, self.hive_warehouse_session, self.json_dataframe(),
                          cols_to_tokenize)

    def test_dataframe_lookup_tokenized_columns_1(self):
        """
        +-----+---------------+
        |  key|valueStringType|
        +-----+---------------+
        |*123*|        string3|
        +-----+---------------+
        """
        cols_to_tokenize = [("string", "string_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key":
                    "extra_value3"
            },
            "string_tokenized": "*123*"
        })

        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session,
                             dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "ceb479e13f41440aaab66e7eaee878636bc23c71238a63d51b9c3028535a78ef"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_2(self):
        """
        +-----+---------------+
        |  key|valueStringType|
        +-----+---------------+
        |*123*|        string3|
        +-----+---------------+
        """
        cols_to_tokenize = [("string", "string_tokenized"), ("array", "array_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "ceb479e13f41440aaab66e7eaee878636bc23c71238a63d51b9c3028535a78ef"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_3(self):
        """
        +-----+---------------+
        |  key|valueStringType|
        +-----+---------------+
        |*123*|        string3|
        |*123*|        string3|
        +-----+---------------+
        """
        cols_to_tokenize = [("string", "string_tokenized"), ("string", "string_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "df35e70a87cd2a447466109d10ad57c254b81aa904aba6de77c1bab113efc538"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_4(self):
        """
        +-----+-----------------------------+
        |  key|valueArrayType(LongType,true)|
        +-----+-----------------------------+
        |*231*|                    [3, 6, 9]|
        +-----+-----------------------------+
        """
        cols_to_tokenize = [("array", "array_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))
        expected = "b1c3712dc4fc5e46876dc5f98c7fa443e271022f3ce708cec5f2ac4fccce5bea"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_5(self):
        """
        +-----+---------------+-----------------------------+
        |  key|valueStringType|valueArrayType(LongType,true)|
        +-----+---------------+-----------------------------+
        |*123*|        string3|                         null|
        |*231*|           null|                    [3, 6, 9]|
        +-----+---------------+-----------------------------+
        """
        cols_to_tokenize = [("string", "string_tokenized"), ("array", "array_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "e8504f534356ffc51c9729152918a3b0bc2f9dc9d319a268e14a67f723b2b953"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_6(self):
        """
        +-----+---------------+-------------+-----------------------------+----------------------------------------------------------------------------------------------+
        |  key|valueStringType|valueLongType|valueArrayType(LongType,true)|valueStructType(List(StructField(extra_key,StringType,true),StructField(key,StringType,true)))|
        +-----+---------------+-------------+-----------------------------+----------------------------------------------------------------------------------------------+
        |*123*|        string3|         null|                         null|                                                                                          null|
        |*456*|           null|            3|                         null|                                                                                          null|
        |*231*|           null|         null|                    [3, 6, 9]|                                                                                          null|
        |*766*|           null|         null|                         null|                                                                          [extra_value3,val...|
        +-----+---------------+-------------+-----------------------------+----------------------------------------------------------------------------------------------+
        """
        cols_to_tokenize = [
            ("string", "string_tokenized"),
            ("int", "int_tokenized"),
            ("array", "array_tokenized"),
            ("dict", "dict_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*",
            "dict_tokenized": "*766*",
            "int_tokenized": "*456*"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "c7cd9e93736a9ea46b79877dad7fd79a298ccfb0227626ed840aa4393151e1e5"
        self.assertEqual(expected, actual)

    def test_dataframe_lookup_tokenized_columns_7(self):
        """
        +----------+--------------------+----------+--------------------+--------------------+--------------------+--------------------+---------+-------------------+---------+---------+---------+---------+---------+-----------+--------------------+---------+--------------------+---------+--------------------+--------------------+--------------------+----------+
        |      7a-t|                7b-t|      7c-t|MainDetails_filename|     _schemaLocation|              _xmlns|                _xsi|file_name|        insert_date|rep001_1a|rep001_2a|rep001_3a|rep001_4a|rep001_5a|  rep001_6a|           rep001_6b|rep001_6c|           rep001_6d|rep001_6e|           rep001_7a|           rep001_7b|           rep001_7c| rep001_7d|
        +----------+--------------------+----------+--------------------+--------------------+--------------------+--------------------+---------+-------------------+---------+---------+---------+---------+---------+-----------+--------------------+---------+--------------------+---------+--------------------+--------------------+--------------------+----------+
        |John Smith|CL owns or contro...|1970-09-01|12345678_123456_R...|urn:fsa-gov-uk:ME...|urn:fsa-gov-uk:ME...|http://www.w3.org...|         |2019-07-04 11:26:39|      yes| [987654]|      yes|      yes|      yes|ABC Limited|Parent undertakin...|       GB|125 Tower Street,...|  CH13579|90851c7fd1de525b4...|6a8d63952a5c53fe4...|67e5993c9869c8a71...|London, UK|
        +----------+--------------------+----------+--------------------+--------------------+--------------------+--------------------+---------+-------------------+---------+---------+---------+---------+---------+-----------+--------------------+---------+--------------------+---------+--------------------+--------------------+--------------------+----------+
        +--------------------+--------------------+
        |              key_id|    value_stringtype|
        +--------------------+--------------------+
        |90851c7fd1de525b4...|          John Smith|
        |6a8d63952a5c53fe4...|CL owns or contro...|
        |67e5993c9869c8a71...|          1970-09-01|
        +--------------------+--------------------+
        """
        cols_to_tokenize = [
            ("7a-t", "rep001_7a"),
            ("7b-t", "rep001_7b"),
            ("7c-t", "rep001_7c")]
        dataframe = self.json_dataframe(json={
            "_schemaLocation": "urn:fsa-gov-uk:MER:REP001:2 file:/H:/DRG/REP001/v2/REP001-Schema.xsd",
            "_xmlns": "urn:fsa-gov-uk:MER:REP001:2",
            "_xsi": "http://www.w3.org/2001/XMLSchema-instance",
            "rep001_4a": "yes",
            "rep001_3a": "yes",
            "rep001_1a": "yes",
            "rep001_5a": "yes",
            "MainDetails_filename": "12345678_123456_REP001_ABC_12345678_12345678_12345678_1.xml",
            "rep001_2a": [987654],
            "rep001_6d": "125 Tower Street, London EC1 5JP",
            "rep001_6c": "GB",
            "rep001_6a": "ABC Limited",
            "rep001_6b": "Parent undertaking of the firm",
            "rep001_6e": "CH13579",
            "7c-t": "1970-09-01",
            "7a-t": "John Smith",
            "7b-t":
                "CL owns or controls 20% or more of the voting rights or capital of the firm",
            "rep001_7d": "London, UK",
            "insert_date": "2019-07-04 11:26:39",
            "file_name": "",
            "rep001_7c": "67e5993c9869c8a71c8d4e589dca073bdf4f1f655cc6ec06c76b7b8a9d1d2d1a",
            "rep001_7a": "90851c7fd1de525b44f2545e31bee5f26483be579003da59246e46df63eab196",
            "rep001_7b": "6a8d63952a5c53fe4d8cae3a3ac9cda376cf142e1d5e4356f77c67f924d899b7"
        })
        actual = self.hash_dataframe(
            dataframe_lookup(hive_warehouse_session=self.hive_warehouse_session, dataframe=dataframe,
                             cols_to_tokenize=cols_to_tokenize))

        expected = "08c8f8236101d13c0233ace1af7263e433e67870c823106d2cbe46c4ae7ea2e1"
        self.assertEqual(expected, actual)

    def test_dataframe_drop_pii_columns_empty(self):
        """
        +---------+--------------------+---+-------+
        |    array|                dict|int| string|
        +---------+--------------------+---+-------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|
        +---------+--------------------+---+-------+
        """
        actual = self.hash_dataframe(
            dataframe_drop_pii_columns(dataframe=self.json_dataframe(), cols_to_tokenize=[]))
        expected = "45ed6fc12e585317d817615bde5f305f6d48f3d2570ec959f8a2da6bda3aff2e"
        self.assertEqual(expected, actual)

    def test_dataframe_drop_pii_columns_1(self):
        """
        +---------------+--------------+-------------+----------------+
        |array_tokenized|dict_tokenized|int_tokenized|string_tokenized|
        +---------------+--------------+-------------+----------------+
        |          *231*|         *766*|        *456*|           *123*|
        +---------------+--------------+-------------+----------------+
        """
        cols_to_tokenize = [
            ("string", "string_tokenized"),
            ("int", "int_tokenized"),
            ("array", "array_tokenized"),
            ("dict", "dict_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*",
            "dict_tokenized": "*766*",
            "int_tokenized": "*456*"
        })
        actual = self.hash_dataframe(
            dataframe_drop_pii_columns(dataframe=dataframe, cols_to_tokenize=cols_to_tokenize))
        expected = "f6843d1139dd1d2ce00228257a66a9ed16da33d6f93db7ccea23477ca12ec0e8"

        self.assertEqual(expected, actual)

    def test_dataframe_drop_pii_columns_2(self):
        """
        +---------+---------------+--------------------+--------------+---+-------------+----------------+
        |    array|array_tokenized|                dict|dict_tokenized|int|int_tokenized|string_tokenized|
        +---------+---------------+--------------------+--------------+---+-------------+----------------+
        |[3, 6, 9]|          *231*|[extra_value3,val...|         *766*|  3|        *456*|           *123*|
        +---------+---------------+--------------------+--------------+---+-------------+----------------+
        """
        cols_to_tokenize = [("string", "string_tokenized")]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            },
            "string_tokenized": "*123*",
            "array_tokenized": "*231*",
            "dict_tokenized": "*766*",
            "int_tokenized": "*456*"
        })
        actual = self.hash_dataframe(
            dataframe_drop_pii_columns(dataframe=dataframe, cols_to_tokenize=cols_to_tokenize))
        expected = "9c55360b336f339f3cb7f4cee90e42956c6e7850f0bb67a092c66b4b849cfb27"
        self.assertEqual(expected, actual)

    def test_dataframe_tokenize_pii_no__cols_to_tokenize(self):
        """
        +---------+--------------------+---+-------+
        |    array|                dict|int| string|
        +---------+--------------------+---+-------+
        |[3, 6, 9]|[extra_value3,val...|  3|string3|
        +---------+--------------------+---+-------+
        +---+
        |key|
        +---+
        +---+

        """
        cols_to_tokenize = []
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            }
        })
        tokenized_dataframe, lookup = tokenize_pii(hive_warehouse_session=self.hive_warehouse_session,
                                                   dataframe=dataframe,
                                                   config_cols_to_tokenize=cols_to_tokenize,
                                                   is_salt=False)
        actual_tokenized_dataframe = self.hash_dataframe(dataframe=tokenized_dataframe)
        actual_lookup = self.hash_dataframe(dataframe=lookup)
        expected_tokenized_dataframe = "45ed6fc12e585317d817615bde5f305f6d48f3d2570ec959f8a2da6bda3aff2e"
        expected_lookup = "1d141e83b429d853355c0c8e56bd8400f0be9e4e9f8b68d2da4f5b01a5f23427"
        self.assertEqual((expected_tokenized_dataframe, expected_lookup), (actual_tokenized_dataframe, actual_lookup))

    def test_dataframe_tokenize_pii(self):
        """
        +---------+--------------------+---+--------------------+
        |    array|                dict|int|    string_tokenized|
        +---------+--------------------+---+--------------------+
        |[3, 6, 9]|[extra_value3,val...|  3|ea0d6ecd6fa692c66...|
        +---------+--------------------+---+--------------------+
        +--------------------+----------------+
        |                 key|value_stringtype|
        +--------------------+----------------+
        |ea0d6ecd6fa692c66...|         string3|
        +--------------------+----------------+
        """
        cols_to_tokenize = ["string,string_tokenized"]
        dataframe = self.json_dataframe(json={
            "string": "string3",
            "int": 3,
            "array": [3, 6, 9],
            "dict": {
                "key": "value3",
                "extra_key": "extra_value3"
            }
        })
        tokenized_dataframe, lookup = tokenize_pii(hive_warehouse_session=self.hive_warehouse_session,
                                                   dataframe=dataframe,
                                                   config_cols_to_tokenize=cols_to_tokenize,
                                                   is_salt=False)
        actual_tokenized_dataframe = self.hash_dataframe(dataframe=tokenized_dataframe)
        actual_lookup = self.hash_dataframe(dataframe=lookup)
        expected_tokenized_dataframe = "e2277c8d13e654b6cf460958f2da15591e68ad506fa14c7b83d395c977d9f49c"
        expected_lookup = "2132b77278396c2c808ef30847fb71dfd1a84d39d712c8eae476e739b2f849a3"
        self.assertEqual((expected_tokenized_dataframe, expected_lookup), (actual_tokenized_dataframe, actual_lookup))
