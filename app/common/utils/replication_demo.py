from pyspark.sql.session import SparkSession
from pyspark_llap import HiveWarehouseSession
from pyspark import SparkConf, Row
from app.common.utils.data_replication import DataReplicator
import sys
import logging


credit_tables_list = [
    "ti_cr_ccpmemberentities_1",
    "ti_cr_clearingmembersaccounts_1",
    "ti_cr_account_position_agricultural_1",
    "ti_cr_account_position_bonds_1",
    "ti_cr_account_position_credit_1",
    "ti_cr_account_position_emissions_1",
    "ti_cr_account_position_energy_coal_1",
    "ti_cr_account_position_energy_oil_1",
    "ti_cr_account_position_energy_other_1",
    "ti_cr_account_position_equities_1",
    "ti_cr_account_position_equity_derivative_1",
    "ti_cr_account_position_fixed_income_1",
    "ti_cr_account_position_freight_1",
    "ti_cr_account_position_fx_1",
    "ti_cr_account_position_metals_1",
    "ti_cr_collateralreceived_1",
    "ti_cr_defaultfundcontribution_1",
    "ti_cr_liquidation_costs_agricultural_1",
    "ti_cr_liquidation_costs_bonds_1",
    "ti_cr_liquidation_costs_credit_1",
    "ti_cr_liquidation_costs_emissions_1",
    "ti_cr_liquidation_costs_energy_coal_1",
    "ti_cr_liquidation_costs_energy_oil_1",
    "ti_cr_liquidation_costs_energy_other_1",
    "ti_cr_liquidation_costs_equities_1",
    "ti_cr_liquidation_costs_equity_derivative_1",
    "ti_cr_liquidation_costs_fixed_income_1",
    "ti_cr_liquidation_costs_freight_1",
    "ti_cr_liquidation_costs_fx_1",
    "ti_cr_liquidation_costs_metals_1",
    "ti_cr_margin_requirements_1",
    "ti_cr_power_of_assessment_1",
    "ti_cr_skininthegame_1"
]

if __name__ == '__main__':
    log = logging.getLogger('Data Replication Execution')
    env = sys.argv[1]

    conf = SparkConf().setAppName("Replication_Demo")
    session = SparkSession.builder \
        .config(conf=conf) \
        .config("hive.exec.dynamic.partition", "true") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
        .config("spark.sql.orc.impl", "native") \
        .config("spark.sql.hive.convertMetastoreOrc", "true") \
        .config("hive.stats.fetch.partition.stats", "true") \
        .config("hive.compute.query.using.stats", "true") \
        .config("spark.sql.crossJoin.enabled", "true") \
        .config("spark.sql.hive.llap", "true") \
        .enableHiveSupport() \
        .getOrCreate()

    hws = HiveWarehouseSession.session(session).build()

    log.info("Staring Data Replication, calling constructor")
    replicator = DataReplicator(env, hws)

    partition_list = [Row(ccp_lei= u'DRFN9AKG851EOVYWH26P', reference= u'CCPSTC329201', version= 1)]
    db = "boe_liv_ccpsst_consume"
    replicator.create_table_replication(db+".ti_cr_reportingheader_1","")
    for table in credit_tables_list:
        replicator.create_table_replication(db+"."+table, partition_list)
    log.info("calling process_outstanding_replications method")
    replicator.process_outstanding_replications('CCPSST')
    log.info("Data replication done.")