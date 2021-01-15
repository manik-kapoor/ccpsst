# Central Counterparty Supervisory Stress Testing (CCP-SST)

This project contains various PySpark and native Python applications that comprise a pipeline to enable the validation
and analysis of CCP Submission Data received via BEEDs.

## Applications



### Data Ingestion - Main Pipeline

The entire pipeline will run as a single application (workflow) and will go through each of all the layers (zones) accordingly.

This logic is located at `app/main.py`.

### Data Ingestion - Raw Zone

The Spark application available in the refined_zone package is responsible for the the refined zone ETL process (joins with reference data).

This application is located at `app/raw_zone`.

### Data Ingestion - Structured Zone

The Spark applications available in the structured_zone package are responsible for the ETL process for the Manifest file and the XML Submission data.

This application is located at `app/structured_zone`.

### Data Ingestion - Refined Zone

The Spark application available in the refined_zone package is responsible for the refined zone ETL process (joins with reference data).

This application is located at `app/refined_zone`.

### Data Ingestion - Consume Zone

The Spark application available in the consume_zone package is responsible for the consume zone process.

This application is located at `app/consume_zone`.

### Drop Partitions

While running the pipeline, if any failure occurs and we need to re-submit a zip file for the ingestion, it might be needed to
drop the corresponding partition. For that we can use the ZDP workflow "<env>_ccpsst_lq_drop_partition" and edit the Hive Variables
ccp_lei, reference and version to match the partition that we want to drop.

## CICD

### Initialise Database

This application sets up the initial state of the Hive databases on the workbench to enable development.

This application is located at `cicd/initialise_database`.

### Zip Package

This application creates the zip package needed to run any application in the project on the workbench using the
`spark-submit` syntax. The packaged zip contains all applications in the `apps` folder along with all their
dependencies.

This application is located at `cicd/zip_package`.

## Workbench Setup

CCP Stress Testing has a dependency on the [Data Quality Framework](https://@almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/DAM_ETL_Framework/_git/dq_framework).

In order to work on the CCP Stress Testing and the Data Quality Framework projects at the same time, any instances of
the DQ Framework installed via PIP should be removed, and instead the path to each repo should be appended to
`.bash_profile` in the local user directory. This will allow the CCP Stress Testing project to use the local working
copy of the DQ Framework, and will also allow the tests to pass.

To remove any instance of the DQ Framework installed via PIP:

```
conda activate <ENVIRONMENT_NAME>
pip uninstall dq-framework
```

Add the path to the `CCP-StressTesting` and `dq_framework` working directories to `.bash_profile`.

```
Example:
    export PYTHONPATH=$PYTHONPATH:$HOME/git/dq_framework:$HOME/git/CCP-StressTesting
```