import re

from etl_framework.common.constants.regex_constants import TABLE_NAME_REGEX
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
from app.refined_zone.etl.credit.account_position_agricultural import AccountPositionAgricultural
from app.refined_zone.etl.credit.account_position_bonds import AccountPositionBonds
from app.refined_zone.etl.credit.account_position_credit import AccountPositionCredit
from app.refined_zone.etl.credit.account_position_emissions import AccountPositionEmissions
from app.refined_zone.etl.credit.account_position_energy_coal import AccountPositionEnergyCoal
from app.refined_zone.etl.credit.account_position_energy_oil import AccountPositionEnergyOil
from app.refined_zone.etl.credit.account_position_energy_other import AccountPositionEnergyOther
from app.refined_zone.etl.credit.account_position_equities import AccountPositionEquities
from app.refined_zone.etl.credit.account_position_equity_derivative import AccountPositionEquityDerivative
from app.refined_zone.etl.credit.account_position_fixed_income import AccountPositionFixedIncome
from app.refined_zone.etl.credit.account_position_freight import AccountPositionFreight
from app.refined_zone.etl.credit.account_position_fx import AccountPositionFx
from app.refined_zone.etl.credit.account_position_metals import AccountPositionMetals
from app.refined_zone.etl.credit.ccp_member_entities import CCPMemberEntitiesCredit
from app.refined_zone.etl.credit.clearing_members_accounts import ClearingMembersAccountsCredit
from app.refined_zone.etl.credit.collateral_received import CollateralReceivedCredit
from app.refined_zone.etl.credit.default_fund_contribution import DefaultFundContributionCredit
from app.refined_zone.etl.credit.liquidation_costs_agricultural import LiquidationCostsAgricultural
from app.refined_zone.etl.credit.liquidation_costs_bonds import LiquidationCostsBonds
from app.refined_zone.etl.credit.liquidation_costs_credit import LiquidationCostsCredit
from app.refined_zone.etl.credit.liquidation_costs_emissions import LiquidationCostsEmissions
from app.refined_zone.etl.credit.liquidation_costs_energy_coal import LiquidationCostsEnergyCoal
from app.refined_zone.etl.credit.liquidation_costs_energy_oil import LiquidationCostsEnergyOil
from app.refined_zone.etl.credit.liquidation_costs_energy_other import LiquidationCostsEnergyOther
from app.refined_zone.etl.credit.liquidation_costs_equities import LiquidationCostsEquities
from app.refined_zone.etl.credit.liquidation_costs_equitiy_derivative import LiquidationCostsEquityDerivative
from app.refined_zone.etl.credit.liquidation_costs_fixed_income import LiquidationCostsFixedIncome
from app.refined_zone.etl.credit.liquidation_costs_freight import LiquidationCostsFreight
from app.refined_zone.etl.credit.liquidation_costs_fx import LiquidationCostsFx
from app.refined_zone.etl.credit.liquidation_costs_metals import LiquidationCostsMetals
from app.refined_zone.etl.credit.margin_requirements import MarginRequirements
from app.refined_zone.etl.credit.power_of_assessment import PowerOfAssessment
from app.refined_zone.etl.credit.reporting_header import ReportingHeaderCredit
from app.refined_zone.etl.credit.skininthegame import SkinInTheGame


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

    @staticmethod
    def run_cr_account_position_agricultural(hc, sz_database, rz_database, table):
        return AccountPositionAgricultural(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_bonds(hc, sz_database, rz_database, table):
        return AccountPositionBonds(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_credit(hc, sz_database, rz_database, table):
        return AccountPositionCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_emissions(hc, sz_database, rz_database, table):
        return AccountPositionEmissions(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_energy_coal(hc, sz_database, rz_database, table):
        return AccountPositionEnergyCoal(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_energy_oil(hc, sz_database, rz_database, table):
        return AccountPositionEnergyOil(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_energy_other(hc, sz_database, rz_database, table):
        return AccountPositionEnergyOther(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_equities(hc, sz_database, rz_database, table):
        return AccountPositionEquities(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_equity_derivative(hc, sz_database, rz_database, table):
        return AccountPositionEquityDerivative(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_fixed_income(hc, sz_database, rz_database, table):
        return AccountPositionFixedIncome(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_freight(hc, sz_database, rz_database, table):
        return AccountPositionFreight(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_fx(hc, sz_database, rz_database, table):
        return AccountPositionFx(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_account_position_metals(hc, sz_database, rz_database, table):
        return AccountPositionMetals(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_ccpmemberentities(hc, sz_database, rz_database, table):
        return CCPMemberEntitiesCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_clearingmembersaccounts(hc, sz_database, rz_database, table):
        return ClearingMembersAccountsCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_collateralreceived(hc, sz_database, rz_database, table):
        return CollateralReceivedCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_defaultfundcontribution(hc, sz_database, rz_database, table):
        return DefaultFundContributionCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_agricultural(hc, sz_database, rz_database, table):
        return LiquidationCostsAgricultural(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_bonds(hc, sz_database, rz_database, table):
        return LiquidationCostsBonds(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_credit(hc, sz_database, rz_database, table):
        return LiquidationCostsCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_emissions(hc, sz_database, rz_database, table):
        return LiquidationCostsEmissions(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_energy_coal(hc, sz_database, rz_database, table):
        return LiquidationCostsEnergyCoal(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_energy_oil(hc, sz_database, rz_database, table):
        return LiquidationCostsEnergyOil(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_energy_other(hc, sz_database, rz_database, table):
        return LiquidationCostsEnergyOther(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_equities(hc, sz_database, rz_database, table):
        return LiquidationCostsEquities(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_equity_derivative(hc, sz_database, rz_database, table):
        return LiquidationCostsEquityDerivative(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_fixed_income(hc, sz_database, rz_database, table):
        return LiquidationCostsFixedIncome(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_freight(hc, sz_database, rz_database, table):
        return LiquidationCostsFreight(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_fx(hc, sz_database, rz_database, table):
        return LiquidationCostsFx(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_liquidation_costs_metals(hc, sz_database, rz_database, table):
        return LiquidationCostsMetals(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_margin_requirements(hc, sz_database, rz_database, table):
        return MarginRequirements(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_power_of_assessment(hc, sz_database, rz_database, table):
        return PowerOfAssessment(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_reportingheader(hc, sz_database, rz_database, table):
        return ReportingHeaderCredit(hc, sz_database, rz_database, table)

    @staticmethod
    def run_cr_skininthegame(hc, sz_database, rz_database, table):
        return SkinInTheGame(hc, sz_database, rz_database, table)
