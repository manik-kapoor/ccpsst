from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, TimestampType, LongType, StringType, IntegerType, StructField, DateType, \
    DecimalType
from pyspark.sql import functions as F
from pyspark_llap import HiveWarehouseSession, HIVE_WAREHOUSE_CONNECTOR
from cicd.utilities.hive import drop_database
from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import write_dataframe_to_hive_table, create_empty_hive_table
from tests.utils.etl_framework_test_case import EtlFrameworkSparkTestCase, define_extra_jars
from etl_framework.common.utils.core_spark import map_df_to_schema, select_on_df_by_schema, read_from_table, \
    insert_into_table

database = "test_db_1"


class TestCoreSpark(EtlFrameworkSparkTestCase):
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
                .config("spark.hadoop.hive.llap.daemon.service.hosts", "@llap0")
                .enableHiveSupport()
                .getOrCreate()
        )

        cls.sparkSession = sparkSession
        cls.sc = cls.sparkSession.sparkContext
        cls.hive_warehouse_session = HiveWarehouseSession.session(cls.sparkSession).build()
        cls.hive_warehouse_session.executeUpdate("set hive.tez.container.size = 1024")

        cls.sc.setLogLevel("INFO")

    @classmethod
    def tearDownClass(self):
        self.sc.stop()
        drop_database(self.hive_warehouse_session, database)

    def test_map_df_to_schema_when_input_all_none(self):
        """
        Run function for all inputs with None. Error must be raised for all inputs.
        """

        schema = StructType([])
        df = self.sparkSession.createDataFrame(self.sc.emptyRDD(), schema)

        self.assertRaises(SystemExit, map_df_to_schema, df=df, mapping=[{}])
        self.assertRaises(SystemExit, map_df_to_schema, df=None, mapping=[{}])
        self.assertRaises(SystemExit, map_df_to_schema, df=df, mapping=None)

    def test_map_df_to_schema_when_input_mappings_empty(self):
        """
        Run function on a simple DataFrame without mappings. Error must be raised.
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])

        self.assertRaises(SystemExit, map_df_to_schema, df=df, mapping=[])

    def test_map_df_to_schema_when_input_mappings_duplicated(self):
        """
        Duplicated schemas must raise an exception.
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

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

        df = self.sparkSession.createDataFrame(data, schema=['id', 'name', 'age'])

        self.assertRaises(SystemExit, map_df_to_schema, df=df, mapping=mapping)

    def test_map_df_to_schema_when_exec_simple(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'new_age',
                'data_type': 'Integer',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'age'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True),
            StructField("new_age", IntegerType(), True)
        ])

        self.assertEquals(actual, expected, msg="Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_complex_cast_timestamp(self):
        """
        Validate that timestamps can be added in the DataFrame
        """

        data = [
            (0, 'Bob', '2018-07-28T02:47:00Z'),
            (1, 'Joe', '1900-01-01T00:00:00Z'),
            (2, 'Sue', '2017-07-28T02:47:00Z'),
            (3, 'Tom', ''),
            (4, 'Ali', None)
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': ['date'],
                'target': 'new_date',
                'data_type': 'Timestamp',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'date'])
        actual = map_df_to_schema(df=df, mapping=mapping)

        expected_data = [
            (0, 'Bob', '2018-07-28 02:47:00'),
            (1, 'Joe', '1900-01-01 00:00:00'),
            (2, 'Sue', '2017-07-28 02:47:00'),
            (3, 'Tom', None),
            (4, 'Ali', None)
        ]

        expected_schema = StructType([
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True),
            StructField("new_date_string", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, schema=expected_schema)
        expected = expected.withColumn(
            "new_date",
            F.unix_timestamp("new_date_string", "yyyy-MM-dd HH:mm:ss").cast(TimestampType())
        ).drop("new_date_string")

        self.assertDataFrameEqual(actual, expected, msg="Expected actual DataFrame schema to accept timestamps.")

    def test_map_df_to_schema_when_exec_complex_cast_all_data_types(self):
        """
        Validate that timestamps can be added in the DataFrame
        """

        data = [
            ('2018-01-04', '10.002', '0', 'Bob', '2018-07-28T02:47:00Z'),
            ('1900-01-01', '10.002', '1', 'Joe', '1900-01-01T00:00:00Z'),
            ('1970-01-04', '10.002', '2', 'Sue', '1970-07-28T02:47:00Z'),
            ('', '0.0', '0', '', ''),
            (None, None, None, None, None)
        ]

        mapping = [
            {
                'source': ['date'],
                'target': 'new_date',
                'data_type': 'Date',
                'is_nullable': True
            },
            {
                'source': ['decimal'],
                'target': 'new_decimal',
                'data_type': 'Decimal',
                'is_nullable': True
            },
            {
                'source': ['int'],
                'target': 'new_int',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['string'],
                'target': 'new_string',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': ['timestamp'],
                'target': 'new_timestamp',
                'data_type': 'Timestamp',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['date', 'decimal', 'int', 'string',
                                                                                 'timestamp'])
        actual = map_df_to_schema(df=df, mapping=mapping)

        from decimal import Decimal
        expected_data = [
            ('2018-01-04', Decimal('10.002'), 0, 'Bob', '2018-07-28T02:47:00Z'),
            ('1900-01-01', Decimal('10.002'), 1, 'Joe', '1900-01-01T00:00:00Z'),
            ('1970-01-04', Decimal('10.002'), 2, 'Sue', '1970-07-28T02:47:00Z'),
            ('', Decimal('0.0'), 0, '', ''),
            (None, None, None, None, None)
        ]

        expected_schema = StructType([
            StructField("new_date", StringType(), True),
            StructField("new_decimal", DecimalType(38, 12), True),
            StructField("new_int", IntegerType(), True),
            StructField("new_string", StringType(), True),
            StructField("new_timestamp", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, schema=expected_schema)
        expected = expected.withColumn("new_date", F.col("new_date").cast(DateType()))
        expected = expected.withColumn(
            "new_timestamp",
            F.unix_timestamp("new_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'").cast(TimestampType())
        )

        self.assertDataFrameEqual(actual, expected, msg="Expected actual DataFrame schema to accept timestamps.")

    def test_map_df_to_schema_when_exec_complex_add_columns(self):
        """
        Check if mapping rule is applied to a df and a new column is added
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'new_age',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': [],
                'target': 'new_job',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'age'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True),
            StructField("new_age", IntegerType(), True),
            StructField("new_job", StringType(), True)
        ])

        self.assertEquals(actual, expected, "Expected actual DataFrame schema to alter to new schema with new column.")

    def test_map_df_to_schema_when_exec_complex_change_order(self):
        """
        Check if mapping rule is applied to a df and column order is changed
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        mapping = [
            {
                'source': ['age'],
                'target': 'new_age',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'age'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_age", IntegerType(), True),
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True),
        ])

        self.assertEquals(actual, expected,
                          "Expected actual DataFrame schema to alter to new schema with different column order")

    def test_map_df_to_schema_when_exec_complex_filter_columns(self):
        """
        Check if mapping rule is applied to a df and with a filtered column
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'age'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True),
        ])

        self.assertEquals(actual, expected,
                          "Expected actual DataFrame schema to alter to new schema with filtered column.")

    def test_map_df_to_schema_when_exec_complex_all_options(self):
        """
        Check if mapping rule is applied to a df applying all transformation types
        """

        data = [
            (0, 'Bob', 25),
            (1, 'Joe', 30),
            (2, 'Sue', 22)
        ]

        mapping = [
            {
                'source': [],
                'target': 'new_job',
                'data_type': 'String',
                'is_nullable': True
            },
            {
                'source': ['age'],
                'target': 'new_age',
                'data_type': 'Integer',
                'is_nullable': True
            },
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'age'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_job", StringType(), True),
            StructField("new_age", IntegerType(), True),
            StructField("new_id", LongType(), True),
        ])

        self.assertEquals(actual, expected, "Expected actual DataFrame schema to alter to new schema - complex.")

    def test_map_df_to_schema_when_exec_coalesce_different_names(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, 'First', 'Other'),
            (1, 'First', 'Other'),
            (2, 'First', 'Other')
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'last_name'],
                'target': 'new_name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'last_name'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_id", LongType(), True),
            StructField("new_name", StringType(), True)
        ])

        self.assertEquals(actual, expected, "Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_coalesce_same_names(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, 'First', 'Other'),
            (1, 'First', 'Other'),
            (2, 'First', 'Other')
        ]

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'other_name'],
                'target': 'name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, schema=['id', 'name', 'other_name'])
        actual = map_df_to_schema(df=df, mapping=mapping).schema

        expected = StructType([
            StructField("new_id", LongType(), True),
            StructField("name", StringType(), True)
        ])

        self.assertEquals(actual, expected, "Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_coalesce_all_have_values(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, 'First', 'Other'),
            (1, 'First', 'Other'),
            (2, 'First', 'Other')
        ]

        actual_schema = StructType([
            StructField("id", LongType(), True),
            StructField("name", StringType(), True),
            StructField("other_name", StringType(), True)
        ])

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'other_name'],
                'target': 'name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, actual_schema)
        actual = map_df_to_schema(df=df, mapping=mapping)

        expected_data = [
            (0, 'First'),
            (1, 'First'),
            (2, 'First')
        ]
        expected_schema = StructType([
            StructField("new_id", LongType(), True),
            StructField("name", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(actual, expected, msg="Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_coalesce_first_has_values(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, 'First', None),
            (1, 'First', None),
            (2, 'First', None)
        ]

        actual_schema = StructType([
            StructField("id", LongType(), True),
            StructField("name", StringType(), True),
            StructField("other_name", StringType(), True)
        ])

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'other_name'],
                'target': 'name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, actual_schema)
        actual = map_df_to_schema(df=df, mapping=mapping)

        expected_data = [
            (0, 'First'),
            (1, 'First'),
            (2, 'First')
        ]
        expected_schema = StructType([
            StructField("new_id", LongType(), True),
            StructField("name", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(actual, expected, msg="Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_coalesce_second_has_values(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where
        all columns are mapped.
        """

        data = [
            (0, None, 'Other'),
            (1, None, 'Other'),
            (2, None, 'Other')
        ]

        actual_schema = StructType([
            StructField("id", LongType(), True),
            StructField("name", StringType(), True),
            StructField("other_name", StringType(), True)
        ])

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'other_name'],
                'target': 'name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, actual_schema)
        actual = map_df_to_schema(df=df, mapping=mapping)

        expected_data = [
            (0, 'Other'),
            (1, 'Other'),
            (2, 'Other')
        ]
        expected_schema = StructType([
            StructField("new_id", LongType(), True),
            StructField("name", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(actual, expected, msg="Expected actual DataFrame schema to alter to new schema.")

    def test_map_df_to_schema_when_exec_coalesce_empty_string(self):
        """
        Check if mapping rule is applied to a df with a small number of columns and where the first column is an empty
        string
        """

        data = [
            (0, '', 'Other'),
            (1, '', 'Other'),
            (2, '', 'Other')
        ]

        actual_schema = StructType([
            StructField("id", LongType(), True),
            StructField("name", StringType(), True),
            StructField("other_name", StringType(), True)
        ])

        mapping = [
            {
                'source': ['id'],
                'target': 'new_id',
                'data_type': 'Long',
                'is_nullable': True
            },
            {
                'source': ['name', 'other_name'],
                'target': 'name',
                'data_type': 'String',
                'is_nullable': True
            }
        ]

        df = self.hive_warehouse_session.session().createDataFrame(data, actual_schema)
        actual = map_df_to_schema(df=df, mapping=mapping)

        expected_data = [
            (0, 'Other'),
            (1, 'Other'),
            (2, 'Other')
        ]
        expected_schema = StructType([
            StructField("new_id", LongType(), True),
            StructField("name", StringType(), True)
        ])

        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(actual, expected)

    def test_select_on_df_by_schema(self):
        """
        Reorder a dataset based on a schema
        """
        data = [
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100)
        ]

        fields = [
            StructField('id', IntegerType()),
            StructField('date', StringType()),
            StructField('name', StringType()),
            StructField('score', IntegerType())
        ]
        schema = StructType(fields)

        df = self.hive_warehouse_session.session().createDataFrame(data, schema)

        expected_data = [
            ('Bob', 0, 100, '2018-01-01'),
            ('Bob', 0, 100, '2018-01-01'),
            ('Bob', 0, 100, '2018-01-01'),
            ('Bob', 0, 100, '2018-01-01')
        ]
        fields = [
            StructField('name', StringType()),
            StructField('id', IntegerType()),
            StructField('score', IntegerType()),
            StructField('date', StringType())
        ]

        expected_schema = StructType(fields)
        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        actual = select_on_df_by_schema(df=df, schema=expected_schema)
        self.assertDataFrameEqual(actual, expected)

    def test_select_on_df_by_schema_subset(self):
        """
        Reorder a dataset based on a schema which is a subset of the original one
        """
        data = [
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100)
        ]

        fields = [
            StructField('id', IntegerType()),
            StructField('date', StringType()),
            StructField('name', StringType()),
            StructField('score', IntegerType())
        ]
        schema = StructType(fields)

        df = self.hive_warehouse_session.session().createDataFrame(data, schema)

        expected_data = [
            (100, 0),
            (100, 0),
            (100, 0),
            (100, 0)
        ]
        fields = [
            StructField('score', IntegerType()),
            StructField('id', IntegerType())
        ]

        expected_schema = StructType(fields)
        expected = self.hive_warehouse_session.session().createDataFrame(expected_data, expected_schema)

        actual = select_on_df_by_schema(df=df, schema=expected_schema)

        self.assertDataFrameEqual(actual, expected)

    def test_select_on_df_by_schema_when_unknown_field_raises_error(self):
        """
        If the desired schema contains unknown an error should be error
        """
        data = [
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100),
            (0, '2018-01-01', 'Bob', 100)
        ]

        fields = [
            StructField('id', IntegerType()),
            StructField('date', StringType()),
            StructField('name', StringType()),
            StructField('score', IntegerType())
        ]
        schema = StructType(fields)

        df = self.hive_warehouse_session.session().createDataFrame(data, schema)

        fields = [
            StructField('name', StringType()),
            StructField('id', IntegerType()),
            StructField('score', IntegerType()),
            StructField('date', StringType()),
            StructField('unknown', StringType()),
        ]

        expected_schema = StructType(fields)
        self.assertRaises(SystemExit, select_on_df_by_schema, df=df, schema=expected_schema)

    def test_read_from_table_when_invalid_input_all_none(self):
        """
        Run function for all inputs with None. Error must be raised for all inputs.
        """

        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=None, database="test", table="test")
        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=self.hive_warehouse_session,
                          database=None, table="test")
        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="test", table=None)

    def test_read_from_table_when_invalid_input_empty_all_string(self):
        """
        Run function for all inputs with None. Error must be raised for all inputs.
        """

        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=self.hive_warehouse_session, database="",
                          table="test")
        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="test", table="")

    def test_read_from_table_when_invalid_table_does_not_exist(self):
        """
        A SystemExit is raised for a non existing table
        """

        table = "invalid_table"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)

        self.assertRaises(SystemExit, read_from_table, self.hive_warehouse_session, database=database, table=table)

    def test_read_from_table_when_valid_empty_table(self):
        """
        Empty DataFrame is returned for an empty table
        """
        table = "test_extract_valid_empty_table"

        self.hive_warehouse_session.createDatabase(database, True)

        columns = []
        columns.append(('key', "INT"))
        columns.append(('value', "STRING"))

        create_empty_hive_table(self.hive_warehouse_session,
                                database=database,
                                table=table,
                                columns=columns)

        actual = read_from_table(self.hive_warehouse_session, database=database, table=table).collect()
        expected = []

        self.assertEquals(actual, expected, "Expected empty DataFrame for empty table")

    def test_read_from_table_when_valid_filter_results_in_empty_df(self):
        """
        Empty DataFrame is returned when where filters results
        """
        table = "test_extract_valid_filter_results_in_empty_df"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate("drop table if exists " + table)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + database + '.' + table + ' (key INT, value STRING) stored as orc')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND)

        predicate = F.col('value') == 'a'

        actual = read_from_table(self.hive_warehouse_session, database=database, table=table,
                                 predicate=predicate).collect()
        expected = []

        self.assertEquals(actual, expected, "Expected empty DataFrame to be returned with excluding where filter")

    def test_read_from_table_when_valid_no_partitions(self):
        """
        Valid DataFrame with no partitions
        """
        table = "test_extract_valid_no_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate("drop table if exists " + table)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + database + '.' + table + ' (key INT, value STRING) stored as orc')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND)

        predicate = F.col('value') == 'Bob'
        actual = read_from_table(self.hive_warehouse_session, database=database, table=table,
                                 predicate=predicate).collect()
        expected = self.sparkSession.createDataFrame([(0, 'Bob')], schema).collect()

        self.assertEquals(actual, expected,
                          "Expected DataFrame to be returned containing the data from the table with no partitions")

    def test_read_from_table_when_valid_with_partitions(self):
        """
        Valid DataFrame with partitions
        """
        table = "test_extract_valid_with_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate('CREATE TABLE IF NOT EXISTS ' + database + '.' + table
                                                  + ' (key INT, value STRING) PARTITIONED BY (dt STRING, id STRING) stored as orc')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('dt', StringType()),
            StructField('id', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-02', 'a1')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("partition", 'dt,id').option("table",
                                                                                                     database + '.' + table).save()

        predicate = (F.col('value') == 'Bob') & (F.col('id') == 'a1')

        actual = read_from_table(self.hive_warehouse_session, database=database, table=table,
                                 predicate=predicate).collect()
        expected = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1')], schema).collect()

        self.assertEquals(actual, expected,
                          "Expected DataFrame to be returned containing the data from the table with partitions")

    def test_read_from_table_when_valid_without_where_filter(self):
        """
        Valid DataFrame with no where filter
        """
        table = "test_extract_valid_without_where_filter"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + database + '.' + table + ' (key INT, value STRING)')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", database + '.' + table).save()

        actual = read_from_table(self.hive_warehouse_session, database=database, table=table).collect()
        expected = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema).collect()

        self.assertEquals(actual, expected,
                          "Expected DataFrame to be returned containing the data from the table without where filter")

    def test_read_from_table_when_valid_with_columns(self):
        """
        Extract specific columns from table
        """
        table = "test_extract_valid_with_columns"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + database + '.' + table + ' (key INT, value STRING, other STRING)')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('other', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', 'A'), (1, 'Sue', 'B')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode('append').option("table", database + '.' + table).save()
        columns = ['other', 'value']

        actual = read_from_table(self.hive_warehouse_session, database=database, table=table, columns=columns).collect()

        expected_fields = [
            StructField('value', StringType()),
            StructField('other', StringType())
        ]
        expected_schema = StructType(expected_fields)
        expected = self.sparkSession.createDataFrame([('A', 'Bob'), ('B', 'Sue')], expected_schema).collect()

        self.assertEquals(actual, expected,
                          "Expected table to be extracted with specified columns")

    def test_read_from_table_when_invalid_columns_do_not_exist(self):
        """
        Invalid execution with columns that don't exist in DataFrame
        """
        table = "test_extract_invalid_columns_do_not_exist"

        self.hive_warehouse_session.executeUpdate('CREATE DATABASE IF NOT EXISTS ' + database)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate(
            'CREATE TABLE IF NOT EXISTS ' + table + ' (key INT, value STRING, other STRING)')

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('other', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', 'A'), (1, 'Sue', 'B')], schema)
        df.write.format(HIVE_WAREHOUSE_CONNECTOR).mode("append").option("table", table).save()
        columns = ['other', 'aaa']

        self.assertRaises(SystemExit, read_from_table, hive_warehouse_session=self.hive_warehouse_session,
                          database=database, table=table, columns=columns)

    def test_insert_into_table_when_input_all_none(self):
        """
        Run function for all inputs with None. Error must be raised for all inputs.
        """

        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database=None, table="table", df="t")
        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="", table="table", df="t")
        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="testdb", table=None, df="t")
        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="testdb", table="", df=None)

    def test_insert_into_table_when_input_empty_all_string(self):
        """
        Run function for all inputs with None. Error must be raised for all inputs.
        """

        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="", table="t", df="t")
        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database="t", table="", df="t")

    def test_insert_into_table_when_invalid_table_does_not_exists(self):
        """
        A SystemExit is raised when loading a table that does not exist
        """
        table = "invalid_table"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)

        self.assertRaises(SystemExit,
                          insert_into_table,
                          hive_warehouse_session=self.hive_warehouse_session,
                          database=database,
                          table=table,
                          df=df)

    def test_insert_into_table_when_invalid_schemas_do_not_match(self):
        """
        A SystemExit is raised when the target table and DataFrame don't have a matching schema
        """
        table = "test_load_invalid_schemas_do_not_match"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "STRING") \
            .column("value", "STRING") \
            .create()

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)

        self.assertRaises(SystemExit, insert_into_table, hive_warehouse_session=self.hive_warehouse_session,
                          database=database, table=table, df=df)

    def test_insert_into_table_when_valid_target_table_without_partitions(self):
        """
        DataFrame is inserted into table without partitions
        """
        table = "test_load_valid_without_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "INT") \
            .column("value", "STRING") \
            .create()

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob'), (1, 'Sue')], schema)

        insert_into_table(hive_warehouse_session=self.hive_warehouse_session, database=database, table=table, df=df)

        actual = self.hive_warehouse_session.executeQuery('SELECT * FROM ' + table).collect()
        expected = self.sparkSession.createDataFrame(
            [
                (0, 'Bob'),
                (1, 'Sue')
            ], schema).collect()

        self.assertEquals(actual, expected,
                          "Expected DataFrame to be inserted into table without partitions")

    def test_insert_into_table_when_valid_target_table_empty(self):
        """
        DataFrame is inserted into empty table
        """
        table = "test_load_valid_with_partitions"

        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "INT") \
            .column("value", "STRING") \
            .partition("dt", "STRING") \
            .partition("id", "STRING") \
            .create()

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('dt', StringType()),
            StructField('id', StringType())
        ]
        schema = StructType(fields)
        df = self.sparkSession.createDataFrame([(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-02', 'a1')], schema)
        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND, partitions='dt,id')

        actual = self.hive_warehouse_session.table(table).collect()
        expected = self.sparkSession.createDataFrame(
            [
                (0, 'Bob', '2018-01-01', 'a1'),
                (1, 'Sue', '2018-01-02', 'a1')
            ], schema).collect()

        self.assertEquals(actual, expected,
                          "Expected DataFrame to be inserted into empty table with partitions")

    def test_insert_into_table_when_valid_target_table_with_data_different_partition(self):
        """
        DataFrame is inserted into table where data exists for different partitions
        """
        table = "test_load_valid_target_table_with_data_different_partition"
        self.hive_warehouse_session.createDatabase(database, True)
        self.hive_warehouse_session.setDatabase(database)
        self.hive_warehouse_session.executeUpdate("drop table if exists " + table)
        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "INT") \
            .column("value", "STRING") \
            .partition("dt", "STRING") \
            .partition("id", "STRING") \
            .create()

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('dt', StringType()),
            StructField('id', StringType())
        ]
        schema = StructType(fields)

        df_table_records = self.sparkSession.createDataFrame(
            [(0, 'Bob', '2018-01-01', 'a1'),
             (1, 'Sue', '2018-01-02', 'a1')],
            schema)

        self.hive_warehouse_session.setDatabase(database)

        write_dataframe_to_hive_table(df_table_records, database, table, HIVE_APPEND, partitions='dt,id')

        df = self.sparkSession.createDataFrame([(2, 'Steve', '2018-01-03', 'a2'), (3, 'Ana', '2018-01-03', 'a2')],
                                               schema)

        write_dataframe_to_hive_table(df, database, table, HIVE_APPEND)

        actual = self.hive_warehouse_session.table(table).collect()
        expected = self.sparkSession.createDataFrame(
            [
                (0, 'Bob', '2018-01-01', 'a1'),
                (1, 'Sue', '2018-01-02', 'a1'),
                (2, 'Steve', '2018-01-03', 'a2'),
                (3, 'Ana', '2018-01-03', 'a2')
            ], schema).collect()

        self.assertEquals(actual, expected,
                          msg="Expected DataFrame to be inserted into table with different partitions")

    def test_insert_into_table_when_valid_target_table_with_data_same_partition(self):
        """
        DataFrame is inserted into table where data exists for the same partitions
        """
        table = "test_load_valid_target_table_with_data_same_partition"

        self.hive_warehouse_session.createDatabase(database, True)

        self.hive_warehouse_session.setDatabase(database)

        self.hive_warehouse_session.createTable(table).ifNotExists() \
            .column("key", "INT") \
            .column("value", "STRING") \
            .partition("dt", "STRING") \
            .partition("id", "STRING") \
            .create()

        fields = [
            StructField('key', IntegerType()),
            StructField('value', StringType()),
            StructField('dt', StringType()),
            StructField('id', StringType())
        ]
        schema = StructType(fields)

        df_table_records = self.sparkSession.createDataFrame(
            [(0, 'Bob', '2018-01-01', 'a1'), (1, 'Sue', '2018-01-01', 'a2')],
            schema)

        self.hive_warehouse_session.setDatabase(database)

        df_table_records.write.format(HIVE_WAREHOUSE_CONNECTOR) \
            .mode("append") \
            .option("table", table) \
            .option("partition", "dt,id") \
            .save()

        df = self.sparkSession.createDataFrame([(2, 'Steve', '2018-01-01', 'a1'), (3, 'Ana', '2018-01-01', 'a2')],
                                               schema)

        partition_list = {
            'a2': 'id',
            '2018-01-01': 'dt',
            'a1': 'id'
        }

        insert_into_table(hive_warehouse_session=self.hive_warehouse_session, database=database, table=table, df=df,
                          partition_list=partition_list)

        actual = self.hive_warehouse_session.table(table).collect()
        expected = self.sparkSession.createDataFrame(
            [
                (2, 'Steve', '2018-01-01', 'a1'),
                (3, 'Ana', '2018-01-01', 'a2')
            ], schema).collect()

        self.assertEquals(actual, expected,
                          msg="Expected DataFrame to be inserted into table with the same partitions")
