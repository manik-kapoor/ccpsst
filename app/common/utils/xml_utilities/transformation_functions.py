import os
from etl_framework.common.utils.app_logger import get_logger
from etl_framework.common.utils.utils_spark import explode_columns, is_schema_the_same, is_column_of_type
from pyspark.sql import functions as F
from etl_framework.common.constants.constants import XML_ROWTAG, HIVE_XML_FORMAT

class_logger = get_logger("ETL-XmlTransformationFunctions")


def set_xml_databrick_jar_dependency(jars=["app/common/utils/xml_utilities/resources/spark-xml_2.10-0.4.1.jar"]):
    """
    Method that attaches the XML databricks JAR dependency automatically into application scope.
    **Please note:** By default, the internally packaged version 2.10-0.4.1 of the JAR is used, ONLY change this if you
    would like to override the default JAR used.

    """
    paths = ",".join([os.path.join(os.path.dirname(__file__), elem) for elem in jars])
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--jars '" + paths + "' pyspark-shell"


def get_xml_dataframe_reader(sql_context):
    """
    Method that returns a Dataframe reader object that is setup to sue the DataBricks XML library (JAR - 2.10-0.4.1).
    Please note that the JAR file must be passed to the SparkContext and be in scope before the dataframe reader can be correctly returned.

    - :param sql_context: HiveContext obj obtained from SparkContext that has reference to JAR
    - :return: The dataframe reader object which will know how to handle XML files generically
    """
    return sql_context.read.format("com.databricks.spark.xml")


def add_rowtag_options(dataframe_reader, options):
    """
    Method that adds a list of rowtag options to a dataframe reader object. The rowTag option is specific to the
    databricks xml package to know where to start processing the xml.

    - :param dataframe_reader: The dataframe reader object
    - :param options: A list of tags
    - :return: The dataframe reader object with all the rowtag options
    """
    class_logger.debug("Adding xml rowTag options " + str(options) + " to DataframeReader")
    return reduce(lambda dfr, option: dfr.option("rowTag", option), options, dataframe_reader)


def flatten_dataframe(nested_dataframe, column_char="_", columns_to_exclude=[]):
    """
    Method to flatten a dataframe with several nested elements. The nested columns will appear with the parent
    tag prepended to them.

    - :param columns_to_exclude: Columns to exclude from flattening
    - :param nested_dataframe: The dataframe with the nested structure
    - :param column_char: The separator to used in the column names to separate the parent tag from the child tag
    - :return: The flattened dataframe
    """
    struct_dtype = "struct"
    array_dtype = "array"

    columns_to_explode = map(lambda c: c[0],
                             filter(lambda c: array_dtype in c[1], nested_dataframe.dtypes))

    columns = [column for column in columns_to_explode if column not in columns_to_exclude]

    exploded_dataframe = explode_columns(dataframe=nested_dataframe, columns=columns)

    nested_columns = [column[0] for column in exploded_dataframe.dtypes if column[1][:6] == struct_dtype]

    flat_columns = reduce(
        lambda flat_columns, column: flat_columns + [column] if column in nested_columns else flat_columns,
        columns_to_exclude, [column[0] for column in exploded_dataframe.dtypes if column[1][:6] != struct_dtype])

    new_nested_columns = reduce(lambda nested_columns, column: [elem for elem in nested_columns if elem != column],
                                columns_to_exclude, nested_columns)

    columns_to_cast = [elem for elem in columns_to_exclude if elem in exploded_dataframe.columns]
    dataframe_with_correct_types = reduce(
        lambda df, column: df.withColumn(column, F.array(column)) if not is_column_of_type(dataframe=df,
                                                                                         column=column) else df,
        columns_to_cast, exploded_dataframe)

    dataframe = dataframe_with_correct_types.select(
        flat_columns + [F.col(nested_column + '.' + column).alias(nested_column + column_char + column) for
                        nested_column in new_nested_columns for column in
                        dataframe_with_correct_types.select(nested_column + '.*').columns])

    return dataframe if is_schema_the_same(first_dataframe=dataframe,
                                           second_dataframe=nested_dataframe) else flatten_dataframe(
        nested_dataframe=dataframe,
        column_char=column_char,
        columns_to_exclude=columns_to_exclude)


def read_xml_as_dataframe(hc, file_path, xml_tag, schema=None):
    """
    Reads XML file as a dataframe.
    Uses an option rowTag to specify from which tag should the XML be parsed

    :param hc: HiveContext
    :param file_path: Path to the XML File
    :param xml_tag: XML Tag to read from
    :param schema
    :return: Dataframe
    """
    return hc.session().read.format(HIVE_XML_FORMAT).option(XML_ROWTAG, xml_tag).load(file_path, schema=schema)
