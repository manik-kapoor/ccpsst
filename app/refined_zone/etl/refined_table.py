from etl_framework.common.constants.constants import HIVE_APPEND
from etl_framework.common.data_access.utils_hive import read_dataframe_from_hive_table, write_dataframe_to_hive_table


class RefinedTable:
    """
    Generic class to represent the common_app functionality across all the refined zone tables
    """

    def __init__(self, hc, sz_database, rz_database, table):
        self.hc = hc
        self.sz_database = sz_database
        self.rz_database = rz_database
        self.table = table

    def extract(self, read_cached_version=False):
        """
        Returns a dataframe from the Hive table attribute
        """
        return read_dataframe_from_hive_table(self.hc, self.sz_database, self.table,
                                              read_cached_version=read_cached_version)

    def load(self, df, partitions=None, cache_df=False):
        """
        Writes the transformed dataframe into the Hive table attribute
        """
        return write_dataframe_to_hive_table(df, self.rz_database, self.table, HIVE_APPEND, partitions=partitions,
                                             cache_df=cache_df)
