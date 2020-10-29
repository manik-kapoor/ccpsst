from pyspark.sql import types as T

spark_data_types = {
    'Binary': T.BinaryType(),
    'Boolean': T.BooleanType(),
    'Date': T.DateType(),
    'Decimal': T.DecimalType(38, 12),
    'Integer': T.IntegerType(),
    'Long': T.LongType(),
    'Numeric': T.NumericType(),
    'String': T.StringType(),
    'Timestamp': T.TimestampType()
}

basic_data_types = {
    'Date': "DATE",
    'Integer': "INT",
    'String': "STRING",
    'Timestamp': "TIMESTAMP"
}