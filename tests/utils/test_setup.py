import os


def get_xml_jars_for_tests():
    """
    Returns list of jars needed for xml tests
    """
    base_path = os.path.abspath(os.path.dirname(__file__))
    jar_path = os.path.join(base_path, "resources/spark-xml_2.10-0.4.1.jar")
    return [jar_path]
