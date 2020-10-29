# Central Counterparty Supervisory Stress Testing (CCP-SST) - Consume Zone

## Overview

The consume zone pipeline will be responsible for copying refined zone tables data into consume zone tables.
Tables at both zone must match in name, structure, schema and partitions (if any). Notification will be send to users in case of success/failure of pipeline.
Master ingestion log table in reference database must be updated with consume zone entry(success/failure)

## Pipeline

The main logic is defined at ```app/consume_zone/pipeline.py``` in the function run_consume.

Considering the number of tables that will need to perform the same (or at least very similar) ETL process, we decided to define base functions with functionality (read/write) into
tables, updating master ingestion log table, sending mail notification to avoid unnecessary code duplication.

Flow define within pipeline is in order -
a) To first check if master ingestion log table contains success entry for refined zone ingestion for given input file name, otherwise failure mail notification will be send to users.
b) To read all tables from refined zone
c) To match if refined zone tables have equivalent schema & structure as per consume zone tables.
d) Write in consume zone tables after above validation.
e) Update master ingestion log table with consume zone entry (success/failure).
f) Send Notification mail to users for the pipeline implementation.

### Optional Submission tables

For a given submission, not all the 10 submission tables in the Refined zone will have data.
As defined in the xsd, below 6 tables may or may not contain data for a given submission:

1.ti_lq_collateralreceived_1
2.ti_lq_liquidityfacilities_1
3.ti_lq_operationalrequirements_1
4.ti_lq_otherinvestments_1
5.ti_lq_physicalsettlements_1
6.ti_lq_reverserepoinvestments_1


While reading data from the Refined zone if any of the above table does not contain any data for the submission in process,
then transformation logic is skipped and no data is written into the Consume zone table for the corresponding Refined zone table.


## Reference Data

Master ingestion log table has used from Reference database. It keeps track of ingestion activity within submission data flows across zones.
This table gets updated with consume zone entry after pipeline executed. It is used as starting point to check if Refined zone executed successfully.