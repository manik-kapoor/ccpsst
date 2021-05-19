# Central Counterparty Supervisory Stress Testing (CCP-SST) - Refined Zone

## Overview

The refined zone pipeline will be responsible for applying any business logic to transform the data available in the structured zone tables and/or joining with Reference Data.
The pipeline will run for both Liquidity and Credit datasets depending on what file is being submitted.

## Pipeline

The main logic is defined at ```app/refined_zone/pipeline.py``` in the function run_refined.

Considering the number of tables that will need to perform the same (or at least very similar) ETL process, we decided to define a base class with shared functionality (read/write)
to avoid unecessary code duplication. This class is available at ```app/refined_zone/etl/refined_table.py```.

All the refined zone implementation for one or more tables should extend the functionality from this base class and implement their own transform() method (see ```app/refined_zone/etl/reporting_header.py``` for an example).
The transform method of each refined table (sub class of refined table) is responsible for performing all of its data modifications/addition (joins with reference edm data and clearingmembersaccount data),
which are required before the data is deemed fit to be written into the refined zone tables.

For the pipeline to know what transformations to apply to a particular table, we use a manager class where according to a regex pattern it will then instantiate the proper table class. The implementation
of this manager is available at [manager.py](app/refined_zone.manager.py). 

The pipeline will only run if there is no mismatch of row count between the Refined/Structured zone tables. If there is a mismatch for any of the tables, nothing will be written into Hive and execution of the pipeline will be stopped.

Pipeline also checks if the current submission file data has already been ingested successfully in the Refined zone by checking for a 'Success' entry in MIL table for refined zone. If yes, the process stops with notification.
Pipeline validates if master ingestion log table has 'Success' entry for execution of the previous zone (structured zone). Only then, it proceeds further for enrichment otherwise process stops
and send notification of failure.

While looping through and reading each of the submission tables from structured zone into a dataframe, the data needs to be filtered for the current submission (xml file), which is identified using following attributes:
1.CCP_LEI
2.REFERENCE
3.VERSION

These attributes are extracted from the submission file name, and the data for each of the submission tables and the reporting_header table is filtered based on these attributes.
Since all the submission tables are partitioned on these same attributes, the filter(ation) process is quite performance friendly.


### Optional Submission tables

For a given submission, not all the 10 submission tables in the structured zone will have data.
As defined in the xsd, below 6 tables may or may not contain data for a given submission:

1.ti_lq_collateralreceived_1
2.ti_lq_liquidityfacilities_1
3.ti_lq_operationalrequirements_1
4.ti_lq_otherinvestments_1
5.ti_lq_physicalsettlements_1
6.ti_lq_reverserepoinvestments_1


While reading data from the Structured zone if any of the above table does not contain any data for the submission in process,
then transformation logic is skipped and no data is written into the Refined zone table for the corresponding Structured Zone table.


## Reference Data

### Party 

As mentioned in the overview section, one of the transformations added in the refined zone is the joining of the reporting header and most of the submission tables (except ti_lq_operationalrequirements_1 and ti_lq_physicalsettlements_1)
with party data to get the columns *edm_ccp_name* (reporting header), *edm_entity_full_name* and *edm_ultimateparent_full_name* (submission tables).

The resulting dataframes should only be written into hive once all the transformations are applied to all the tables.

### Currency Codes

For the Currency codes , we need to join the submission tables with the Currency EDM data, filtered by the input file name.
A new column with boolean values will be added to refined zone tables to determine whether currency exists or not. Join is happening on the
basis of reporting start date and curreny code columns.

The main logic is defined in ```app/refined_zone/enrichment/currency_codes.py```

### Country Codes

For the Country codes , we need to join the submission tables with the Country EDM data, filtered by the input file name.
A new column with boolean values will be added to refined zone tables to determine whether country codes exists or not. Join is happening on the
basis of reporting start date and iso_3_digit_code columns.

The main logic is defined in ```app/refined_zone/enrichment/country_codes.py```

### FX Rates

For the FX Rates we need to calculate the amount in GBP that the submission file contains. For this, we join the FX rates data
and multiply by the column 'mid_price' whenever the data provider is BoE.

The main logic is defined is ```app/refined_zone/enrichment/fx_rates.py```

### FX Rates - Credit only

For the CCP data we need to get the credit quality for the particular LEI. This value will come from the table boe_env_ccp.tstg_clearingm_member.
The main logic is defined is ```app/refined_zone/enrichment/ccp.py```

### Master Ingestion log

Master ingestion log table has used from Reference database. It keeps track of ingestion activity within submission data flows across zones.
This table gets updated with refined zone entry after pipeline executed. It is also used as starting point to check if Structured zone executed successfully.