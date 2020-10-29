def read_json_as_dataframe(hc, sc, json_path):
    """
    Function to read Json files as a dataframe

    :param hc: HiveContext
    :param sc: SparkContext
    :param json_path: Path to the JSON file
    :return: Dataframe
    """
    df = hc.read.json(sc.wholeTextFiles(json_path).values())
    return df

