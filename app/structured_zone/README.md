# Central Counterparty Supervisory Stress Testing (CCP-SST) - Structured Zone

The structured zone package contains all the logic to ingest the XML submission data and the Manifest file. Both the files should have a different Spark application responsible for any transformation prior to the ingestion of both the files into the corresponding Hive tables.

## Manifest file

The main logic for the ingestion of the manifest file is defined at ```etl_framework/structured_zone/manifest/worker.py``` where the ETL process happens.

### Extract

Even though a manifest file is an XML file, due do its structure, the Spark XML Package is not able to parse it accordingly since it only allows to extract values from tags and not attributes. For this reason, we defined a manifest file parser to extract any tag or attribute necessary and then convert it to a dataframe.

The tags/attributes currently being extracted from the manifest are the following:

- Entity ID
- Submission Pack ID
- Submission Pack Version
- Submission Date Time
- Entity Name
- Reference
- Original File Uploaded

### Transformation

Besides the tags/attributes mentioned, there's also a need to add extra columns to the dataframe: Those are:

- Manifest File Name
- XML File Name
- Project name

## XML file

The main logic for the ingestion of the submission data is defined at ```etl_framework/structured_zone/xml_ingestion/worker.py```.
Basically, every XML received will be responsible to populate 11 different tables (10 submission tables and 1 table for the reporting header).
Along with XML submission data, additional columns can be added in each tables. Inclusion of these column is handled by json file. It makes the ingestion framework generic for same set of rules and input data.
To make it as generic as possible - and also to make it easier to test - we defined a JSON config file (available at ```etl_framework/structured_zone/xml_ingestion/resources/config.json```) which contains below main keys:

- **tag**

The XML tag for Spark to read from. (For those familiar with the Spark XML Package from Databricks, it will be used as the *rowTag* option).

- **columns_to_rename** 

An array of strings with the older column name and the new one (separated by a comma).

- **columns_to_cast**

An array of strings with the older column name and the new data type to cast to.

- **table**

The corresponding table on Hive

- **columns_to_add**

Additional columns (apart from submission files) to added in header and submission tables.These can come from manifest, constants or predefine columns.
Manifest columns are basically fetched from all tags in manifest files.
There are few predefined columns available as well - load_time,input_file_name(submission input file name),ingestion_id(bedrock generated),unique_id(hash of all columns of table)
A constant can be used as column value. All combination of column type can be used along with transformation.

- **submission_exclude_columns**

columns which are part of header table but not to include in submission tables

- **submission_tables_partitions**

Submission table partitioned on these column.

For each submission, we also join some of the reporting header dataframe columns, including the Reference and Version which
are extract from the file name using regex patterns (defined at ```etl_framework/common/constants/regex_constants.py```).


### Optional Submission tables/tags

Not all the 10 submission tables/tags are mandatory. As defined in the xsd, there are 6 optional tags in XML file:
1.CollateralReceived
2.ReverseRepoInvestments
3.OtherInvestments
4.PhysicalSettlements
5.LiquidityFacilities
6.OperationalRequirements

While reading data from the XML file if any of the above tag is unavailable, then transformation logic is skipped and no data is written into the Structured zone table for the corresponding tag.



### Optional Submission tables/tags

Not all the 10 submission tables/tags are mandatory. As defined in the xsd, there are 6 optional tags in XML file:
1.CollateralReceived
2.ReverseRepoInvestments
3.OtherInvestments
4.PhysicalSettlements
5.LiquidityFacilities
6.OperationalRequirements

While reading data from the XML file if any of the above tag is unavailable, then transformation logic is skipped and no data is written into the Structured zone table for the corresponding tag.


### Validation

Before the actual ingestion starts, there is a validation in place to check if the CCP LEI tag that the Reporting Header contains exists in the Party reference table. If there is no entries
in the Party table for that particular LEI and Reporting Period Start, the pipeline should be interrupted.

### Tests

We have to functional tests which will simulate the behaviour of an ingestion of both the files.
To run the tests, do the following:

```
python -m pytest tests/functional/structured_zone
```