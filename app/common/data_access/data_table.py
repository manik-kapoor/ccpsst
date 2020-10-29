class DataTable:
    """
    Abstract class representing methods relating to a workbook in the source data excel.
    """

    def __init__(self):
        self.table_name = None
        self.schema = None
