from etl_framework.common.constants.constants import HIVE_CSV_FORMAT


def read_csv_as_dataframe(hc, file_path, schema, headers=True):
    """
    Reads a csv file from hdfs and transforms it into a spark data frame.
    :param sc: The hive context.
    :param file_path: The path to the csv file in hdfs.
    :param schema: The schema for the file.
    :param headers: Include csv headers
    :return: The contents of the file as dataframe.
    """
    headers = str(headers).lower()
    return hc.read.format(HIVE_CSV_FORMAT).option("header", headers).load(file_path, schema=schema)


def write_dataframe_to_csv(df, file_path):
    """
    Writes a spark data frame to a csv file in hdfs.
    :param df: The data frame frame to store.
    :param file_path: The path to the csv file in hdfs.
    :return:
    """

    df.write.format(HIVE_CSV_FORMAT).option("header", "true").save(file_path)
