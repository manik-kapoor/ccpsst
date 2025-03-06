import unittest
from datetime import datetime

from etl_framework.common.utils.etl_framework_test_case import EtlFrameworkSparkTestCase
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

from app.refined_zone.enrichment import party
from app.refined_zone.tables.credit.ccp_member_entities import CCPMemberEntities as tbl_cr
from app.refined_zone.tables.enrichment.party import PartyTable as p
from app.refined_zone.tables.liquidity.cash_payments_receipts import CashPaymentsReceiptsRefined as tbl_f
from app.refined_zone.tables.liquidity.ccp_member_entities import CCPMemberEntitiesRefined as tbl_a
from app.refined_zone.tables.liquidity.clearing_members_accounts import ClearingMemberAccountsRefined as tbl_b
from app.refined_zone.tables.liquidity.collateral_received import CollateralReceivedRefined as tbl_c
from app.refined_zone.tables.liquidity.default_fund_contribution import DefaultFundContributionRefined as tbl_i
from app.refined_zone.tables.liquidity.liquidity_facilities import LiquidityFacilitiesRefined as tbl_h
from app.refined_zone.tables.liquidity.other_investments import OtherInvestmentsRefined as tbl_e
from app.refined_zone.tables.liquidity.reverse_repo_Investments import ReverseRepoInvestmentsRefined as tbl_d
from app.refined_zone.tables.reporting_header import ReportingHeaderTableRefined as r


class TestEDMParty(EtlFrameworkSparkTestCase):

    @classmethod
    def setUp(cls):
        TestEDMParty.initialize_spark_session()
        cls.data = [
            ('213800UC9Y217JGUQ791', 'CME', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '90910930819ISIJIJE12', 'legal_1'),
            ('213800LG4U725KXYFF25', 'Nex', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'), None,
             'legal_2'),
            ('512392UC9Y217JGUQ791', 'OWI', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'), None,
             'legal_3'),
            ('90910930819ISIJIJE12', 'IDE', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'), None,
             'legal_4'),
            ('90910930819ISIJIJE11', 'IDE', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800LG4U725KXYFF25', 'legal_5'),
            ('90910930819ISIJIJE13', 'Nex', 'Party name 1', datetime.strptime('2020-01-01', '%Y-%m-%d'),
             '213800LG4U725KXYFF25', 'legal_6')
        ]

        cls.fields = [
            StructField(p.LEI, StringType()),
            StructField(p.FULL_NAME, StringType()),
            StructField(p.FILE_NAME, StringType()),
            StructField(p.FILE_DATE, DateType()),
            StructField(p.IS_ULTIMATELY_CONSOLIDATED_BY, StringType()),
            StructField(p.LEGAL_JURISDICTION, StringType())

        ]

        cls.schema = StructType(cls.fields)

        cls.party_df = cls.sparkSession.createDataFrame(cls.data, cls.schema)

    def test_join_reporting_header(self):
        data = [
            ('213800UC9Y217JGUQ791', 1, datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(r.CCP_LEI, StringType()),
            StructField(r.VERSION, IntegerType()),
            StructField(r.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        expected_data = [
            ('213800UC9Y217JGUQ791', 1, datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME')
        ]

        expected_schema = StructType([StructField(r.CCP_LEI, StringType()),
                                      StructField(r.VERSION, IntegerType()),
                                      StructField(r.REPORTING_PERIOD_START, DateType()),
                                      StructField(r.EDM_CCP_NAME, StringType())])

        expected_df = self.sparkSession.createDataFrame(expected_data, expected_schema)
        actual_df = party.join_reporting_header(df, self.party_df)

        self.assertDataFrameEqual(expected_df, actual_df)

    def test_join_ccp_member_entities(self):
        # Table A Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_a.ENTITY_LEI, StringType()),
            StructField(tbl_a.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_a.ENTITY_LEI, StringType()),
            StructField(tbl_a.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_a.EDM_ENTITY_FULL_NAME, StringType()),
            StructField(tbl_a.EDM_ULTIMATEPARENT_FULL_NAME, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME', 'IDE'),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'OWI', None)

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_a, tbl_a.ENTITY_LEI,
                                             tbl_a.EDM_ENTITY_FULL_NAME, tbl_a.EDM_ULTIMATEPARENT_FULL_NAME)
        self.assertDataFrameEqual(expected, actual)

    def test_join_clearing_members_accounts(self):
        # Table B Test Dataframe
        data = [
            ('90910930819ISIJIJE11', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_b.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_b.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_b.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_b.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('90910930819ISIJIJE11', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'IDE', 'Nex'),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'OWI', None)

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_b, tbl_b.CLEARINGMEMBER_LEI,
                                             tbl_b.EDM_CLEARINGMEMBER_FULL_NAME,
                                             tbl_b.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME)

        self.assertDataFrameEqual(expected, actual)

    def test_join_collateral_received(self):
        # Table C Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('AAAA', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-03', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_c.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(tbl_c.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_c.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(tbl_c.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_c.EDM_COLLATERAL_CUSTODIAN_FULL_NAME, StringType()),
            StructField(tbl_c.EDM_COLLATERAL_CUSTODIAN_ULTIMATEPARENT_FULL_NAME, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME', 'IDE'),
            ('AAAA', datetime.strptime('2020-01-02', '%Y-%m-%d'), None, None),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-03', '%Y-%m-%d'), 'OWI', None)

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_c, tbl_c.COLLATERAL_CUSTODIAN_LEI,
                                             tbl_c.EDM_COLLATERAL_CUSTODIAN_FULL_NAME,
                                             tbl_c.EDM_COLLATERAL_CUSTODIAN_ULTIMATEPARENT_FULL_NAME)

        self.assertDataFrameEqual(expected, actual)

    def test_join_reverse_repo_Investments(self):
        # Table D Test Dataframe
        data = []

        fields_counterparty = [
            StructField(tbl_d.REVERSEREPO_COUNTERPARTY_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        fields_investmentagent = [
            StructField(tbl_d.REVERSEREPO_INVESTMENTAGENT_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        fields_custodian = [
            StructField(tbl_d.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType())
        ]

        schema_counterparty = StructType(fields_counterparty)
        schema_investmentagent = StructType(fields_investmentagent)
        schema_custodian = StructType(fields_custodian)

        df_counterparty = self.sparkSession.createDataFrame(data, schema_counterparty)
        df_investmentagent = self.sparkSession.createDataFrame(data, schema_investmentagent)
        df_custodian = self.sparkSession.createDataFrame(data, schema_custodian)

        # Expected Dataframe
        expected_fields_counterparty = [
            StructField(tbl_d.REVERSEREPO_COUNTERPARTY_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_d.EDM_REVERSEREPO_COUNTERPARTY_FULL_NAME, StringType()),
            StructField(tbl_d.EDM_REVERSEREPO_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]
        expected_fields_investmentagent = [
            StructField(tbl_d.REVERSEREPO_INVESTMENTAGENT_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_d.EDM_REVERSEREPO_INVESTMENTAGENT_FULL_NAME, StringType()),
            StructField(tbl_d.EDM_REVERSEREPO_INVESTMENTAGENT_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]
        expected_fields_custodian = [
            StructField(tbl_d.COLLATERAL_CUSTODIAN_LEI, StringType()),
            StructField(tbl_d.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_d.EDM_COLLATERAL_CUSTODIAN_FULL_NAME, StringType()),
            StructField(tbl_d.EDM_COLLATERAL_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]

        expected_schema_counterparty = StructType(expected_fields_counterparty)
        expected_schema_investmentagent = StructType(expected_fields_investmentagent)
        expected_schema_custodian = StructType(expected_fields_custodian)

        expected_data = []

        expected_counterparty = self.sparkSession.createDataFrame(expected_data, expected_schema_counterparty)
        expected_investmentagent = self.sparkSession.createDataFrame(expected_data, expected_schema_investmentagent)
        expected_custodian = self.sparkSession.createDataFrame(expected_data, expected_schema_custodian)

        # Actual dataframe
        actual_counterparty = party.join_submission_table(df_counterparty, self.party_df, tbl_d,
                                                          tbl_d.REVERSEREPO_COUNTERPARTY_LEI,
                                                          tbl_d.EDM_REVERSEREPO_COUNTERPARTY_FULL_NAME,
                                                          tbl_d.EDM_REVERSEREPO_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME)
        actual_investmentagent = party.join_submission_table(df_investmentagent, self.party_df, tbl_d,
                                                             tbl_d.REVERSEREPO_INVESTMENTAGENT_LEI,
                                                             tbl_d.EDM_REVERSEREPO_INVESTMENTAGENT_FULL_NAME,
                                                             tbl_d.EDM_REVERSEREPO_INVESTMENTAGENT_ULTIMATE_PARENT_FULL_NAME)
        actual_custodian = party.join_submission_table(df_custodian, self.party_df, tbl_d,
                                                       tbl_d.COLLATERAL_CUSTODIAN_LEI,
                                                       tbl_d.EDM_COLLATERAL_CUSTODIAN_FULL_NAME,
                                                       tbl_d.EDM_COLLATERAL_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME)

        self.assertDataFrameEqual(expected_counterparty, actual_counterparty)
        self.assertDataFrameEqual(expected_investmentagent, actual_investmentagent)
        self.assertDataFrameEqual(expected_custodian, actual_custodian)

    def test_join_other_investments(self):
        # Table E Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('90910930819ISIJIJE13', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ792', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields_counterparty = [
            StructField(tbl_e.INVESTMENT_COUNTERPARTY_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType())
        ]

        fields_investmentagent = [
            StructField(tbl_e.INVESTMENT_AGENT_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType())
        ]

        fields_custodian = [
            StructField(tbl_e.INVESTMENT_CUSTODIAN_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType())
        ]

        schema_counterparty = StructType(fields_counterparty)
        schema_investmentagent = StructType(fields_investmentagent)
        schema_custodian = StructType(fields_custodian)

        df_counterparty = self.sparkSession.createDataFrame(data, schema_counterparty)
        df_investmentagent = self.sparkSession.createDataFrame(data, schema_investmentagent)
        df_custodian = self.sparkSession.createDataFrame(data, schema_custodian)

        # Expected Dataframe
        expected_fields_counterparty = [
            StructField(tbl_e.INVESTMENT_COUNTERPARTY_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_e.EDM_INVESTMENT_COUNTERPARTY_FULL_NAME, StringType()),
            StructField(tbl_e.EDM_INVESTMENT_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]
        expected_fields_investmentagent = [
            StructField(tbl_e.INVESTMENT_AGENT_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_e.EDM_INVESTMENT_AGENT_FULL_NAME, StringType()),
            StructField(tbl_e.EDM_INVESTMENT_AGENT_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]
        expected_fields_custodian = [
            StructField(tbl_e.INVESTMENT_CUSTODIAN_LEI, StringType()),
            StructField(tbl_e.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_e.EDM_INVESTMENT_CUSTODIAN_FULL_NAME, StringType()),
            StructField(tbl_e.EDM_INVESTMENT_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]

        expected_schema_counterparty = StructType(expected_fields_counterparty)
        expected_schema_investmentagent = StructType(expected_fields_investmentagent)
        expected_schema_custodian = StructType(expected_fields_custodian)

        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME', 'IDE'),
            ('90910930819ISIJIJE13', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'Nex', 'Nex'),
            ('512392UC9Y217JGUQ792', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None)
        ]

        expected_counterparty = self.sparkSession.createDataFrame(expected_data, expected_schema_counterparty)
        expected_investmentagent = self.sparkSession.createDataFrame(expected_data, expected_schema_investmentagent)
        expected_custodian = self.sparkSession.createDataFrame(expected_data, expected_schema_custodian)

        # Actual dataframe
        actual_counterparty = party.join_submission_table(df_counterparty, self.party_df, tbl_e,
                                                          tbl_e.INVESTMENT_COUNTERPARTY_LEI,
                                                          tbl_e.EDM_INVESTMENT_COUNTERPARTY_FULL_NAME,
                                                          tbl_e.EDM_INVESTMENT_COUNTERPARTY_ULTIMATE_PARENT_FULL_NAME)
        actual_investmentagent = party.join_submission_table(df_investmentagent, self.party_df, tbl_e,
                                                             tbl_e.INVESTMENT_AGENT_LEI,
                                                             tbl_e.EDM_INVESTMENT_AGENT_FULL_NAME,
                                                             tbl_e.EDM_INVESTMENT_AGENT_ULTIMATE_PARENT_FULL_NAME)
        actual_custodian = party.join_submission_table(df_custodian, self.party_df, tbl_e,
                                                       tbl_e.INVESTMENT_CUSTODIAN_LEI,
                                                       tbl_e.EDM_INVESTMENT_CUSTODIAN_FULL_NAME,
                                                       tbl_e.EDM_INVESTMENT_CUSTODIAN_ULTIMATE_PARENT_FULL_NAME)

        self.assertDataFrameEqual(expected_counterparty, actual_counterparty)
        self.assertDataFrameEqual(expected_investmentagent, actual_investmentagent)
        self.assertDataFrameEqual(expected_custodian, actual_custodian)

    def test_join_cash_payments_receipts(self):
        # Table F Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ790', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields_associated = [
            StructField(tbl_f.ASSOCIATED_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType())
        ]

        fields_backup = [
            StructField(tbl_f.BACKUP_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType())
        ]

        schema_associated = StructType(fields_associated)
        schema_backup = StructType(fields_backup)

        df_associated = self.sparkSession.createDataFrame(data, schema_associated)
        df_backup = self.sparkSession.createDataFrame(data, schema_backup)

        # Expected Dataframe
        expected_fields_associated = [
            StructField(tbl_f.ASSOCIATED_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_f.EDM_ASSOCIATED_PAYMENTBANK_FULL_NAME, StringType()),
            StructField(tbl_f.EDM_ASSOCIATED_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]
        expected_fields_backup = [
            StructField(tbl_f.BACKUP_PAYMENTBANK_LEI, StringType()),
            StructField(tbl_f.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_f.EDM_BACKUP_PAYMENTBANK_FULL_NAME, StringType()),
            StructField(tbl_f.EDM_BACKUP_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]

        expected_schema_associated = StructType(expected_fields_associated)
        expected_schema_backup = StructType(expected_fields_backup)

        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d'), 'CME', 'IDE'),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None),
            ('512392UC9Y217JGUQ790', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None)
        ]

        expected_associated = self.sparkSession.createDataFrame(expected_data, expected_schema_associated)
        expected_backup = self.sparkSession.createDataFrame(expected_data, expected_schema_backup)

        # Actual dataframe
        actual_associated = party.join_submission_table(df_associated, self.party_df, tbl_f,
                                                        tbl_f.ASSOCIATED_PAYMENTBANK_LEI,
                                                        tbl_f.EDM_ASSOCIATED_PAYMENTBANK_FULL_NAME,
                                                        tbl_f.EDM_ASSOCIATED_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME)
        actual_backup = party.join_submission_table(df_backup, self.party_df, tbl_f,
                                                    tbl_f.BACKUP_PAYMENTBANK_LEI,
                                                    tbl_f.EDM_BACKUP_PAYMENTBANK_FULL_NAME,
                                                    tbl_f.EDM_BACKUP_PAYMENTBANK_ULTIMATE_PARENT_FULL_NAME)

        self.assertDataFrameEqual(expected_associated, actual_associated)
        self.assertDataFrameEqual(expected_backup, actual_backup)

    def test_join_liquidity_facilities(self):
        # Table H Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d')),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_h.LIQUIDITY_PROVIDER_LEI, StringType()),
            StructField(tbl_h.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_h.LIQUIDITY_PROVIDER_LEI, StringType()),
            StructField(tbl_h.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_h.LIQUIDITY_PROVIDER_FULL_NAME, StringType()),
            StructField(tbl_h.LIQUIDITY_PROVIDER_ULTIMATE_PARENT_FULL_NAME, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d'), 'CME', 'IDE'),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-02', '%Y-%m-%d'), 'OWI', None)

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_h, tbl_h.LIQUIDITY_PROVIDER_LEI,
                                             tbl_h.LIQUIDITY_PROVIDER_FULL_NAME,
                                             tbl_h.LIQUIDITY_PROVIDER_ULTIMATE_PARENT_FULL_NAME)

        self.assertDataFrameEqual(expected, actual)

    def test_join_default_fund_contribution(self):
        # Table I Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('213800LG4U725KXYFF25', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_i.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_i.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_i.CLEARINGMEMBER_LEI, StringType()),
            StructField(tbl_i.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_i.EDM_CLEARINGMEMBER_FULL_NAME, StringType()),
            StructField(tbl_i.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME', 'IDE'),
            ('213800LG4U725KXYFF25', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'Nex', None),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'OWI', None)

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_i,
                                             tbl_i.CLEARINGMEMBER_LEI,
                                             tbl_i.EDM_CLEARINGMEMBER_FULL_NAME,
                                             tbl_i.EDM_CLEARINGMEMBER_ULTIMATEPARENT_FULL_NAME)

        self.assertDataFrameEqual(expected, actual)

    def test_join_cr_member_entities(self):
        # Table CR Test Dataframe
        data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d')),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'))
        ]

        fields = [
            StructField(tbl_cr.ENTITY_LEI, StringType()),
            StructField(tbl_cr.REPORTING_PERIOD_START, DateType())
        ]

        schema = StructType(fields)
        df = self.sparkSession.createDataFrame(data, schema)

        # Expected Dataframe
        expected_fields = [
            StructField(tbl_cr.ENTITY_LEI, StringType()),
            StructField(tbl_cr.REPORTING_PERIOD_START, DateType()),
            StructField(tbl_cr.EDM_ENTITY_FULLNAME, StringType()),
            StructField(tbl_cr.EDM_ULTIMATEPARENT_FULLNAME, StringType()),
            StructField(tbl_cr.EDM_LEGAL_JURISDICTION, StringType())
        ]

        expected_schema = StructType(expected_fields)
        expected_data = [
            ('213800UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'CME', 'IDE', 'legal_1'),
            ('AAAA', datetime.strptime('2020-01-01', '%Y-%m-%d'), None, None, None),
            ('512392UC9Y217JGUQ791', datetime.strptime('2020-01-01', '%Y-%m-%d'), 'OWI', None, 'legal_3')

        ]
        expected = self.sparkSession.createDataFrame(expected_data, expected_schema)

        # Actual dataframe
        actual = party.join_submission_table(df, self.party_df, tbl_cr, tbl_cr.ENTITY_LEI,
                                             tbl_cr.EDM_ENTITY_FULLNAME,
                                             tbl_cr.EDM_ULTIMATEPARENT_FULLNAME,
                                             credit=True,
                                             credit_output_column=tbl_cr.EDM_LEGAL_JURISDICTION)
        self.assertDataFrameEqual(expected, actual)


if __name__ == '__main__':
    unittest.main()
