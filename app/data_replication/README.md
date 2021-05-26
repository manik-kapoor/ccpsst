# Central Counterparty Supervisory Stress Testing (CCP-SST) - Data Replication

## Overview

The data replication process will be responsible for copying data across clusters or within cluster. It copies data from source (CDR env) consume zone to target (ANA env) consume zone tables.
The pipeline will run for both Liquidity and Credit dataset depending on what file is being submitted.
Tables at both environments(source & target) must match in name, structure, schema and partitions (if any). Notification will be send to users in case of success/failure of pipeline.
Master ingestion log table in reference database must be updated with data replication entry(success/failure)


## Process

The main logic is defined at ```app/data_replication/run_replication.py``` in the function run_dr.

Considering the number of tables that will need to perform the same (or at least very similar) Data Replication process, we decided to define base functions with functionality copying data across, 
updating master ingestion log table, sending mail notification to avoid unnecessary code duplication.

Data Replication flow define within pipeline is in order -

a) To first check if consume zone pipeline has created _ready_to_replicate suffixed input xml HDFS file. Data replication loops through these files one by one.

b) If input xml file(s) exists in hdfs location with suffix _ready_to_replicate, data replication checks if master ingestion log table contains success entry for consume zone ingestion for given input file name, otherwise failure mail notification will be send to users
   and process will look if any other file exists with _ready_to_replicate suffix.
   
c) Similarly it checks if any success entry doesn't exists for data replication in MIL for same file, otherwise failure mail notification will be send to users and process will look if any other file exists with _ready_to_replicate suffix.

d) Once process goes through above checks and validates, it converts file name from _ready_to_replicate to _running.

e) It calls run_dr function for replication of the file. Process extract partitions - ccp_lei, reference, version and dataset name from input file name at HDFS.

f) Within run_dr, it first initiates constructor of core data replication module with env and dataset values. Later export , transfer and import processes runs for partition within each table.

g) It clears _running input file once DR successfully executed, otherwise it rename _running back to _ready_to_replicate.

h) Update master ingestion log table with data replication entry (success/failure).

i) Send Notification mail to users for the process implementation.

j) Replication process scheduled every day for a fixed no of occurrences i.e. 4,6,8 hours depends on project & business requirements.

k) for each run, it checks if there is no _running file exist which means there is a previous replication process is still running. Latest triggered DR sends failure notification in case and exits, otherwise it checks for _ready_to_replicate file
   to process.It sends notification if there is no file exists at HDFS location to replicate.


## Copying application yarn logs to HDFS

After completion of data replication process, yarn logs related to current application id moved HDFS directory.

 HDFS Directory - <\env>/data/raw/ccpsst/logs/
 
 Name of Log File - <\applicationId>_<\Current timestamp>.log
 
 
## Reference Data

Master ingestion log table has used from Reference database. It keeps track of ingestion activity within submission data flows across zones.
This table gets updated with data replication entry after process executed. It is used as starting point of data replication activity to check if Consume zone executed successfully.