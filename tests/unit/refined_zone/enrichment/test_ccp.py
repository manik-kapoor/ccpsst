import unittest

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql.types import StructType, StructField, StringType

from app.refined_zone.enrichment import ccp
from app.refined_zone.tables.credit.ccp_member_entities import CCPMemberEntities as TBL
from app.refined_zone.tables.enrichment.ccp import CCPTable


class TestEDMCountryCodes(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestEDMCountryCodes.initialize_spark_session()
        cls.data = [
            ('LMEC', '123', 'PRIM'),
            ('LMEC', '123', 'HIGR'),
            ('LMEC', '123', 'UMGR'),
            ('LMEC', '123', 'NIGS'),
            ('LMEC', '123', 'HISP'),
            ('LMEC', '123', 'SURI'),
            ('LMEC', '123', 'EXSP'),
            ('LMEC', '123', 'DFIM'),
            ('LMEC', '123', 'INDF'),
            ('LMEC', '224', 'PRIM'),
            ('LMEC', '224', 'PRIM'),
            ('LMEC', '224', 'LMGR'),
            ('LMEC', '224', 'NIGS'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'HISP'),
            ('LMEC', '300', 'INDF'),
            ('LMEC', '500', 'INDF'),
            ('LMEC', '600', 'NIGS'),
            ('LMEC', '600', 'SURI'),
            ('LMEC', '600', 'SURI')
        ]

        cls.fields = [
            StructField(CCPTable.CCP, StringType()),
            StructField(CCPTable.LEIID, StringType()),
            StructField(CCPTable.CREDITQUALITY, StringType())
        ]

        cls.schema = StructType(cls.fields)

        cls.ccp_dataframe = cls.sparkSession.createDataFrame(cls.data, cls.schema)

    def test_extract_credit_quality(self):
        df = self.ccp_dataframe
        df = ccp.extract_credit_quality(df, CCPTable.CREDITQUALITY)

        expected_data = [
            ('LMEC', '123', 'INDF'),
            ('LMEC', '300', 'INDF'),
            ('LMEC', '600', 'SURI'),
            ('LMEC', '224', 'NIGS'),
            ('LMEC', '500', 'INDF')
        ]

        fields = [
            StructField(CCPTable.CCP, StringType()),
            StructField(CCPTable.LEIID, StringType()),
            StructField(CCPTable.CREDITQUALITY, StringType())
        ]

        expected_schema = StructType(fields)
        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)

        self.assertDataFrameEqual(expected_df, df)

    def test_join_ccp_dataframe(self):
        data = [
            ('600', 'test', 'CMECE'),
            ('200', 'test1', 'LMEC')
        ]

        fields = [
            StructField(TBL.ENTITY_LEI, StringType()),
            StructField(TBL.ENTITY_FULLNAME, StringType()),
            StructField(TBL.EDM_CCP_NAME, StringType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('200', 'test1', 'LMEC', None),
            ('600', 'test', 'CMECE', 'SURI')
        ]

        expected_schema = StructType([
            StructField(TBL.ENTITY_LEI, StringType()),
            StructField(TBL.ENTITY_FULLNAME, StringType()),
            StructField(TBL.EDM_CCP_NAME, StringType()),
            StructField(TBL.CCP_CM_CREDIT_RATING, StringType())

        ])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = ccp.join_ccp_dataframe(df, self.ccp_dataframe)

        self.assertDataFrameEqual(expected_df, actual_df)


if __name__ == '__main__':
    unittest.main()
