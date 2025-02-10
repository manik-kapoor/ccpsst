import unittest

from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase

from app.refined_zone.etl.credit.ccp_member_entities import CCPMemberEntitiesCredit
from app.refined_zone.tables.credit.ccp_member_entities import CCPMemberEntities as cr
from app.refined_zone.tables.enrichment.ccp import CCPTable as ccp
from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as rh
from tests.utils import test_setup


class TestRefinedZoneTransform(EtlFrameworkSparkTestCase):

    @staticmethod
    def add_extra_spark_configs():
        return [('spark.dynamicAllocation.enabled', 'true'),
                ('spark.dynamicAllocation.maxExecutors', '5'),
                ('spark.executors.core', '2')]

    @classmethod
    def setUpClass(cls):
        TestRefinedZoneTransform.initialize_spark_session(jars=test_setup.get_xml_jars_for_tests(),
                                                          config=cls.add_extra_spark_configs())
        data = [
            ('213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-01', '%Y-%m-%d')
             )
        ]

        fields = [
            StructField(cr.ENTITY_LEI, StringType()),
            StructField(rh.FILE_NAME, StringType()),
            StructField(rh.REPORTING_PERIOD_START, DateType()),
            StructField(rh.REPORTING_PERIOD_END, DateType())

        ]

        schema = StructType(fields)
        cls.df = cls.sparkSession.createDataFrame(data, schema)

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()

    @staticmethod
    def get_reporting_header_dataframe(self):
        data = [
            ('213800UC9Y217JGUQ791', 'CMECE', 'CMEC', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-30', '%Y-%m-%d'))
        ]

        fields = [
            StructField(rh.CCP_LEI, StringType()),
            StructField(rh.CCP_NAME, StringType()),
            StructField(rh.EDM_CCP_NAME, StringType()),
            StructField(rh.REPORTING_PERIOD_START, DateType()),
            StructField(rh.REPORTING_PERIOD_END, DateType())
        ]

        schema = StructType(fields)

        return self.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_party_dataframe(self):
        data = [
            (300078321, '213800UC9Y217JGUQ791', 'CME', 'file_n', '2020-01-01', 301022397, 'LJ', 'LCZ7XYGSLJUHFXXNXD88'),
            (301022397, 'LCZ7XYGSLJUHFXXNXD88', 'CME Gr', 'file_n', '2020-01-01', None, 'US', None),
            (300055783, '213800LG4U725KXYFF25', 'Nex', 'file_n', '2020-01-01', None, 'Legal Jur.', 'UC'),
            (500000000, '512392UC9Y217JGUQ791', 'OWI', 'file_n', '2020-01-01', 122222222, 'Legal Jur.', 'UC'),
            (122222222, '90910930819ISIJIJE12', 'IDE', 'file_n', '2020-01-01', None, 'Legal Jur.', 'UC'),
            (122222221, '90910930819ISIJIJE11', 'IDE', 'file_n', '2020-01-01', 122222221, 'LJ', 'UC'),
            (122222111, '90910930819ISIJIJE13', 'Nex', 'file_n', '2020-01-01', 122221111, 'Legal Jur.', 'UC')
        ]

        fields = [
            StructField(p.EDM_PARTY_IDENTIFIER, IntegerType()),
            StructField(p.LEI, StringType()),
            StructField(p.FULL_NAME, StringType()),
            StructField(p.FILE_NAME, StringType()),
            StructField(p.FILE_DATE, StringType()),
            StructField(p.ULTIMATE_PARENT, IntegerType()),
            StructField(p.LEGAL_JURISDICTION, StringType()),
            StructField(p.IS_ULTIMATELY_CONSOLIDATED_BY, StringType())
        ]

        schema = StructType(fields)

        return self.sparkSession.createDataFrame(data, schema)

    @staticmethod
    def get_ccp_data(self):
        data = [
            ('LMEC', '213800UC9Y217JGUQ791', 'PRIM'),
            ('LMEC', '213800UC9Y217JGUQ791', 'HIGR'),
            ('LMEC', '213800UC9Y217JGUQ791', 'UMGR'),
            ('LMEC', '213800UC9Y217JGUQ791', 'NIGS'),
            ('LMEC', '213800UC9Y217JGUQ791', 'HISP')
        ]

        fields = [
            StructField(ccp.CCP, StringType()),
            StructField(ccp.LEIID, StringType()),
            StructField(ccp.CREDITQUALITY, StringType())
        ]

        schema = StructType(fields)

        return self.sparkSession.createDataFrame(data, schema)

    def test_pipeline_transform(self):
        expected_data = [
            ('213800UC9Y217JGUQ791', 'CMECE_Liquidity_2020-08-21T195301_BTL3254981_V2',
             datetime.strptime('2020-01-01', '%Y-%m-%d'),
             datetime.strptime('2020-01-01', '%Y-%m-%d'),
             'CMEC', 'HISP', 'CME', 'CME Gr', 'LJ'
             )
        ]

        fields = [
            StructField(cr.ENTITY_LEI, StringType()),
            StructField(rh.FILE_NAME, StringType()),
            StructField(rh.REPORTING_PERIOD_START, DateType()),
            StructField(rh.REPORTING_PERIOD_END, DateType()),
            StructField(cr.EDM_CCP_NAME, StringType()),
            StructField(cr.CCP_CM_CREDIT_RATING, StringType()),
            StructField(cr.EDM_ENTITY_FULLNAME, StringType()),
            StructField(cr.EDM_ULTIMATEPARENT_FULLNAME, StringType()),
            StructField(cr.EDM_LEGAL_JURISDICTION, StringType())
        ]

        expected_schema = StructType(fields)

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual = CCPMemberEntitiesCredit(self.sparkSession, 'sz_db', 'rz_db', 'test_table').\
            transform(df=self.df, rh_df=self.get_reporting_header_dataframe(self),
                      party_df=self.get_party_dataframe(self), ccp_df=self.get_ccp_data(self))
        self.assertDataFrameEqual(expected_df, actual)


if __name__ == '__main__':
    unittest.main()
