# Central Counterparty Supervisory Stress Testing (CCP-SST)

## Overview

This project contains a PySpark application responsible for the ingestion of CCP submission files for two datasets (Liquidity and Credit) in XML format. The files are submitted via BEEDs and automatically picked up on a landing zone folder by ZDP which will then trigger the Spark job.

## Runtime Requirements

- Python 3.10
- Spark 3

The project is configured and deployed to run on the Spark 3 runtime and Python 3.10 environment.

### Applications


#### Data Ingestion - Main Pipeline

The entire pipeline will run as a single application (workflow) and will go through each of all the layers (zones) accordingly.

This logic is located at `app/main.py`.

#### Data Ingestion - Raw Zone

The Spark application available in the refined_zone package is responsible for the refined zone ETL process (joins with reference data).

This application is located at `app/raw_zone`.

For more detail regarding the Raw Zone process please refer to the [Raw Zone documentation](app/raw_zone/README.md).

#### Data Ingestion - Structured Zone

The Spark applications available in the structured_zone package are responsible for the ETL process for the Manifest file and the XML Submission data.

This application is located at `app/structured_zone`.

For more detail regarding the Structured Zone process please refer to the [Structured Zone documentation](app/structured_zone/README.md).

#### Data Ingestion - Refined Zone

The Spark application available in the refined_zone package is responsible for the refined zone ETL process (joins with reference data).

This application is located at `app/refined_zone`.

For more detail regarding the Refined Zone process please refer to the [Refined Zone documentation](app/refined_zone/README.md).

#### Data Ingestion - Consume Zone

The Spark application available in the consume_zone package is responsible for the consume zone process.

This application is located at `app/consume_zone`.

For more detail regarding the Consume Zone process please refer to the [Consume Zone documentation](app/consume_zone/README.md).


#### Data Replication - Consume Zone to Target DB

The Spark application available in the data_replication package is responsible for the data replication process.

This application is located at `app/data_replication/run_replication.py`.

For more detail regarding the Data Replication process please refer to the (app/data_replication/README.md).


#### Drop Partitions

While running the pipeline, if any failure occurs, and we need to re-submit a zip file for the ingestion, it might be needed to
drop the corresponding partition. For that we can use the ZDP workflow "<env>_ccpsst_lq_drop_partition" and edit the Hive Variables
ccp_lei, reference and version to match the partition that we want to drop.

#### CICD

For build and deployment of the application to any environment there are two Jenkins pipelines that should be used. The build pipeline will package the code and upload it to
Artifactory. On the other hand, the deployment pipeline will download the selected version and distributed to the right location. 

For a more detailed overview on how the Jenkins pipelines work, please refer to [this](cicd/hub2/README.md)  README.md file

#### Tests
Tests can be run by executing the script - /tests/run_all_tests.sh - `bash run_all_tests.sh`

For Spark 3 test execution, use `/tests/run_all_tests_spark3.py`.

May need to run the tests within /tests/unit/structured_zone/xml_ingestion/test_validation separately

#### version 1.3.0

The following changes have been added for the CCP SST credit schema for 2024:
1. Change enumeration “ValueType” by adding option “Gamma”. The full list of allowed values would be: “Position Value”, “DV01”, “PV01”, “Gamma”
2. Change in reporting of FX positions: addition of column “QuoteISOCurrency” after “ISOCurrency” with the same specification for table - AccountPositionFX

#### version 1.4.0
- Pipeline upgrade to Python 3.7

#### version 1.5.0
- Migration to Cloudera cloud

#### version 1.5.1
- Implement schema change: ccp_cred_v1.2 -> ccp_cred_v1.3

#### version 2.0.0
- Refactor of the entire codebase to accommodate the new CR 2027 dataset and processing pipeline, while maintaining support for legacy Credit/Liquidity datasets.

### version 2.1.0
- Upgrade to Spark 3, Python 3.10