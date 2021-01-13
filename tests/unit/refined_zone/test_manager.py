import unittest

from app.refined_zone.etl.liquidity.ccp_member_entities import CCPMemberEntities
from app.refined_zone.etl.refined_table import RefinedTable
from app.refined_zone.etl.liquidity.reporting_header import ReportingHeader
from app.refined_zone.manager import TableManager


class TestTableManager(unittest.TestCase):

    def test_get_table_instance_should_return_correct_instance(self):
        reporting_header_table = 'ti_lq_reportingheader_1'
        manager = TableManager()
        instance = manager.get_table_instance(RefinedTable('hc', 'sz_db', 'rz_db', reporting_header_table))
        self.assertTrue(isinstance(instance, ReportingHeader))

        ccp_member_entites = 'ti_lq_ccpmemberentities_1'
        instance = manager.get_table_instance(RefinedTable('hc', 'sz_db', 'rz_db', ccp_member_entites))
        self.assertTrue(isinstance(instance, CCPMemberEntities))

    def test_get_table_instance_should_fail_for_incorrect_table_name(self):
        table_name = 'ti_wrongtable_1'
        manager = TableManager()
        table = RefinedTable('hc', 'sz_db', 'rz_db', table_name)
        self.assertRaises(AttributeError, lambda: manager.get_table_instance(table))
