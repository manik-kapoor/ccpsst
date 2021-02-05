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

## Raw Zone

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

