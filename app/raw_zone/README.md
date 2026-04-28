# Central Counterparty Supervisory Stress Testing (CCP-SST)

## Pre-Ingestion

This package contains the main functionality to extract the XML and Manifest files and send both to HDFS.

Before extracting the XML file, a unique name for the file is generated. This will help to keep track of what file was ingested and will also be used as input for tables used further down in the pipeline.

The file name convention will contain the name of the zip file appended and will be the following:

*zip_name*\_*CCPName*\_*CCPLei*\_*Dataset*\_*Timestamp*\_*Reference*\_*Version*

The zip file will have the following structure:

├── zip                   
    ├── ShreddedFiles/                    # Folder that will contain the file to be ingested
    ├── XML/                              # Folder that will contain two XML files with metadata generated from the Beeds process
    ├── manifest_file                     # Manifest file with the same name as the zip

The CCPName and CCPLei will be extracted from one of the files that the XML/ folder will contain. To know what will be the right file, we need to parse the manifest and extract the value from the tag        schemaDataXMLFileName.

The dataset, reference and version are all extracted from the Manifest file.

The tags are defined in a config file available at ```app/raw_zone/pre_ingestion/resources/dev_config.json```.

## CR 2027 Pre-Ingestion & Raw Zone

### Overview

CR 2027 (Credit dataset: `CCPSTC`) uses the same pre-ingestion entry point as Legacy Credit/Liquidity but with a dedicated config file and an independent raw zone processing path.

> **Note:** Old Credit submission files are no longer accepted by this pipeline. This behaviour was discussed and agreed with users before the implementation work started.

### Pre-Ingestion

The pre-ingestion process is identical in structure for all datasets:

1. **Zip integrity check** — validates the file has been fully downloaded and is not corrupt
2. **Content check** — verifies the zip contains both a `.manifest` file and an XML file under `ShreddedFiles/`; also handles nested zips
3. **CCP LEI extraction** — reads from the `XML/` folder using a dataset-specific config:
   - Legacy (Liquidity/Credit): `ccp_lei_path = Root/ARD/Legal_Entity_Identifier/`, tag `value`
   - CR 2027: `ccp_lei_path = Root/ReportingHeader`, tag `ccp_lei`
4. **XML filename generation** — constructs a unique name: `<zip_name>_<CCPName>_<CCPLei>_<Dataset>_<Timestamp>_<Reference>_<Version>`
5. **HDFS upload** — XML is uploaded to `<xml_hdfs_path>/<ccp_name>/<dataset_name>/`; manifest is uploaded to `<manifest_hdfs_path>/`

**CR 2027 uses a separate config file**: `app/raw_zone/pre_ingestion/resources/config_cr_2027.json`

The `--json-config` argument passed to the pre-ingestion script determines which config is used, so no code changes are required to differentiate datasets at this stage.

### Raw Zone — Routing

Once files are on HDFS, `run_raw()` in `app/raw_zone/worker.py` is called. After reading and parsing the manifest, the filename is inspected via `extract_ccp_identity_from_filename()`. If `DATASET_NAME == 'CCPSTC'`, the call is routed to the dedicated `run_raw_cr_2027()` function. Liquidity submissions continue on the legacy path.

```
run_raw()
  ├── parse manifest → extract xml_file_name
  ├── extract_ccp_identity_from_filename()
  │     ├── DATASET_NAME == 'CCPSTC'  →  run_raw_cr_2027()
  │     └── DATASET_NAME == 'CCPSTL'  →  legacy Liquidity path
```

### Raw Zone — CR 2027 Processing (`run_raw_cr_2027`)

1. **Manifest check** — confirms manifest file exists on HDFS; writes MIL INITIATION_FAILURE and exits if not
2. **Manifest parsing** — extracts `xml_file_name`, `ccp_name`, and other metadata
3. **XML check** — confirms XML file exists at `<xml_hdfs_path>/<ccp_name>/CCPSTC/<xml_name>`; removes manifest and exits if not
4. **MIL initialisation** — writes INITIATION_SUCCESS to the Master Ingestion Log
5. **XSD validation** — loads `app/raw_zone/resources/cr_2027_schema.xsd` and validates the XML; handles both `str` and `bytes` content transparently
   - **Pass** → writes VALIDATION_SUCCESS to MIL, removes manifest from HDFS, returns tuple
   - **Fail** → writes error log file, writes VALIDATION_FAILURE to MIL, removes manifest and XML from HDFS, sends email notification and exits

**Returns** (same contract as legacy `run_raw`):
```
(xml_file_name, config, xml_hdfs_absolute_path, manifest_values)
```

where `config` is loaded from `app/structured_zone/xml_ingestion/resources/cr_2027_config.json`.

---

## Raw Zone (Legacy — Liquidity/Credit)

Once the files are available on HDFS, a Post-Ingestion workflow will be triggered and the ETL process will start. On this stage the following will happen:

- Check if the manifest and xml files are available on HDFS.
- Validates the XML schema
- Write any success/failure entry on the Master Ingestion Log

Once finished, the application will return:

- the XML file name
- the config dictionary for a particular dataset type (Liquidity/Credit)
- XML hdfs path
- the manifest file contents and 
- the manifest hdfs path

all these to be used as input for the structured, refined and consume zone applications.

### Pre-Ingestion Script Usage

Since Bedrock does not allow to call python scripts as Pre-Ingestion processes, we needed to create a Bash script to invoke the actual python code.
This script is available at:

```app/pre_ingestion/scripts/run_pre_ingestion.sh```

And to be used just run the following:

```
./run_pre_ingestion.sh -i <path_to_zip_file> -j <path_to_config.json>  -x <xml_hdfs_path> -m <manifest_hdfs_path> -b <python_path> -l <log_location> -s <sender_email> -r <recipient_email> -p <path_to_python_script> -z <etl_manifest_folder> -y <etl_xml_folder> -e <environment>
```

The *recipient-email* and *sender-email* are matched against a Regex to check if both arguments have BoE domains. If that's not the case, the email notification should not be sent.
This is useful for testing to avoid causing any potential issues with the email server.

### PYTHONPATH

If running the application in the command line, it might be necessary to define the PYTHONPATH environment variable by doing the following:

```
export PYTHONPATH=$PYTHONPATH:/path/to/project/CCP-StressTesting
```

### Troubleshooting

When running the application as a Pre-Ingestion Script on Bedrock, it is necessary to also define the Pyspark python path.
The reason for this is that the ETL Framework has some Pyspark functions in the *utils_functions.py* script.

If needed, just add the following to the PYTHONPATH:

```
export PYTHONPATH=$PYTHONPATH:/usr/hdp/2.5.0.0-1245/spark/python/lib/py4j-0.9-src.zip:/usr/hdp/2.5.0.0-1245/spark/python/
```

Note: This is not an issue when running locally on the workbench

