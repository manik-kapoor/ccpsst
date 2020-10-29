# Initialise Database

This application automates the creation of the databases and tables required for the CCPSST project on a workbench,
in order to enable development using Hive tables.

**NOTE** - This application is _only_ for use on a workbench for development.

## Metastore

To use this application, it must be run from PyCharm. When the application runs, a `metastore_db` folder is created
which represents the persisted state of the hive database on the workbench.

Only applications that reference this metastore instance will be aware of the newly created database after this
application has finished executing, so it is recommended to set all CCPSST applications run from PyCharm to use the same
working directory, including this application.

Assuming that an application has already been run once in PyCharm already, go to `Run` -> `Edit Configurations`. For
each application listed under `Python`, set `Working directory` to the top level of the project structure.

```
Example:
    /home/331447/git/CCP-StressTesting
```

## Command Line Arguments

```
Usage:
    python pipeline.py /
        --app-name <APP_NAME> /
        --structured-database <STRUCTURED_DATABASE> /
        --dq-database <DQ_DATABASE>

Example PyCharm Parameters:
    --app-name initialise_database --structured-database boe_dev_ccpsst_structured --dq-database boe_dev_ccpsst_dq
```