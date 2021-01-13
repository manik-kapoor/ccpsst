import re

from app.common.constants.regex_constants import TABLE_NAME_REGEX
from app.refined_zone.etl.liquidity.cash_payments_receipts import CashPaymentsReceipts
from app.refined_zone.etl.liquidity.ccp_member_entities import CCPMemberEntities
from app.refined_zone.etl.liquidity.clearing_members_accounts import ClearingMembersAccounts
from app.refined_zone.etl.liquidity.collateral_received import CollateralReceived
from app.refined_zone.etl.liquidity.default_fund_contribution import DefaultFundContribution
from app.refined_zone.etl.liquidity.liquidity_facilities import LiquidityFacilities
from app.refined_zone.etl.liquidity.operational_requirements import OperationalRequirements
from app.refined_zone.etl.liquidity.other_investments import OtherInvestments
from app.refined_zone.etl.liquidity.physical_settlements import PhysicalSettlements
from app.refined_zone.etl.liquidity.reporting_header import ReportingHeader
from app.refined_zone.etl.liquidity.reverse_repo_investments import ReverseRepoInvestments


class TableManager(object):
    """
    Class responsible to manage the flow of the refined zone application
    """

    def get_table_instance(self, refined_table):
        """
        Dynamic function to instantiate the proper etl class at runtime according to the table name.

        :param: RefinedTable instance
        """
        method_name = 'run_' + re.search(TABLE_NAME_REGEX, refined_table.table).groups()[0]
        method = getattr(self, method_name)
        return method(refined_table.hc, refined_table.sz_database, refined_table.rz_database, refined_table.table)

    @staticmethod
    def run_lq_reportingheader(hc, sz_database, rz_database, table):
        return ReportingHeader(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_ccpmemberentities(hc, sz_database, rz_database, table):
        return CCPMemberEntities(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_clearingmembersaccounts(hc, sz_database, rz_database, table):
        return ClearingMembersAccounts(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_collateralreceived(hc, sz_database, rz_database, table):
        return CollateralReceived(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_otherinvestments(hc, sz_database, rz_database, table):
        return OtherInvestments(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_reverserepoinvestments(hc, sz_database, rz_database, table):
        return ReverseRepoInvestments(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_cashpaymentsreceipts(hc, sz_database, rz_database, table):
        return CashPaymentsReceipts(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_physicalsettlements(hc, sz_database, rz_database, table):
        return PhysicalSettlements(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_liquidityfacilities(hc, sz_database, rz_database, table):
        return LiquidityFacilities(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_defaultfundcontribution(hc, sz_database, rz_database, table):
        return DefaultFundContribution(hc, sz_database, rz_database, table)

    @staticmethod
    def run_lq_operationalrequirements(hc, sz_database, rz_database, table):
        return OperationalRequirements(hc, sz_database, rz_database, table)
