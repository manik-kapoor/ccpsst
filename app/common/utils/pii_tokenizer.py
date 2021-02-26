import time
from pyspark.sql import functions as F

from pyspark.sql.functions import concat, sha2, rand
from pyspark.sql.types import StringType, StructField, StructType
from pyspark_llap import HiveWarehouseSession
from etl_framework.common.utils import utils_spark
from app_logger import get_logger

class_logger = get_logger("BOE-PiiTokenizer")


def tokenize_pii(hive_warehouse_session, dataframe, config_cols_to_tokenize, is_salt=True):
    """
    Tokenize Personal Identifiable Information (PII). PII data will be tokenized with hashed values.
    A lookup table will be created with hashed values and original values.

    This is the high-level function driving the rest of the functions in the class.

    - :param hive_warehouse_session: [HiveWarehouseSession] the current Hive session
    - :param dataframe: dataframe with pii
    - :param cols_to_tokenize: [(source_name, target_name)] list of tuples with column to tokenize and column with
             tokenized values
    - :param is_salt: Boolean for if there needs to be SALT added to Hash
    - :return: tokenized_dataframe, lookup_dataframe
    """
    cols_to_tokenize = utils_spark.get_list_of_values_from_string(strings_to_separate=config_cols_to_tokenize)

    class_logger.debug("Create dataframe with tokenized columns " + str(cols_to_tokenize) + " and a lookup table")
    
    dataframe_with_tokenized_columns = tokenize_dataframe_columns(dataframe=dataframe,
                                                                  cols_to_tokenize=cols_to_tokenize,
                                                                  salt=rand(int(time.time())) if is_salt else 0)

    lookup_dataframe = dataframe_lookup(hive_warehouse_session=hive_warehouse_session,
                                        dataframe=dataframe_with_tokenized_columns,
                                        cols_to_tokenize=cols_to_tokenize)

    tokenized_dataframe = utils_spark.drop_columns(dataframe=dataframe_with_tokenized_columns,
                                                   columns=[x[0] for x in cols_to_tokenize])

    return tokenized_dataframe, lookup_dataframe


def tokenize_dataframe_columns(dataframe, cols_to_tokenize, salt):
    """
    Facility to tokenize PII

    - :param dataframe: dataframe with pii
    - :param cols_to_tokenize: [(source_name, target_name)] list of tuples with column to tokenize and column
    with tokenized values
    - :param salt: should be a random value to make the hash stronger; for testing a constant seed must be used
    - :return: dataframe with original columns and tokanized columns appended
    """
    class_logger.debug("Create dataframe with tokenized columns " + str(cols_to_tokenize))
    source_cols = [x[0] for x in cols_to_tokenize]
    dict_cols_to_tokenize = {}
    for x in cols_to_tokenize:
        dict_cols_to_tokenize[x[0]] = x[1]
    return reduce(lambda acc, x: acc.withColumn(dict_cols_to_tokenize[x],
                                                sha2(concat(F.col(x).cast(StringType()), F.lit(salt)),
                                                     256)) if x in source_cols else acc,
                  dataframe.schema.names, dataframe)


def dataframe_lookup(hive_warehouse_session, dataframe, cols_to_tokenize):
    """
    Lookup table so that authorized users can access PII.

    - :param hive_warehouse_session: [HiveWarehouseSession]  the current Hive session
    - :param dataframe: dataframe with tokenized values and original values conforming with the list of tuples
            cols_to_tokenize
    - :param cols_to_tokenize: [(source_name, target_name)] list of tuples with column to tokenize and column
            with tokenized values
    - :return: returns a dataframe with a key column with the hashed values and the original PII. A column for each type
            of possible dataframe type is created
    """
    class_logger.debug("Create dataframe with with lookup values " + str(cols_to_tokenize))
    schema = StructType([StructField("key_id", StringType(), False)])
    empty_dataframe = utils_spark.create_empty_dataframe_with_schema(hive_warehouse_session.session(), schema=schema)
    return reduce(utils_spark.union_different_schema_dataframes,
                  filter(lambda x: x is not None,
                         create_key_value_dataframes(dataframe=dataframe, cols_to_tokenize=cols_to_tokenize))).filter(
        F.col("key_id").isNotNull()) if cols_to_tokenize else empty_dataframe


def create_key_value_dataframes(dataframe, cols_to_tokenize):
    """
    Helper function for dataframe_lookup.

    - :param dataframe: dataframe with tokenized values and original values conforming with the list of tuples
            cols_to_tokenize
    - :param cols_to_tokenize: [(source_name, target_name)] list of tuples with column to tokenize and column
            with tokenized values
    - :return: result of combination
    """

    return map(
        lambda x: dataframe.select(x[1], x[0]).withColumnRenamed(x[1], "key_id").withColumnRenamed(x[0],
                                                                                                   "value_" + str(
                                                                                                       dataframe.select(
                                                                                                           x[
                                                                                                               0]).schema.fields[
                                                                                                           0].dataType).lower()) if
        x[0] in dataframe.schema.names and x[1] in dataframe.schema.names else None,
        cols_to_tokenize)


def dataframe_drop_pii_columns(dataframe, cols_to_tokenize):
    """
    Drops columns with PII.

    - :param dataframe: dataframe from which untokenized columns are going to be dropped
    - :param cols_to_tokenize: [(source_name, target_name)] list of tuples with column to tokenize and column
            with tokenized values
    - :return: dataframe resulting from dropping PII columns
    """

    class_logger.debug("Drops pii columns from dataframe " + str(cols_to_tokenize))
    source_cols = [x[0] for x in cols_to_tokenize]
    return reduce(lambda acc, x: acc.drop(x) if x in source_cols else acc, dataframe.schema.names, dataframe)
