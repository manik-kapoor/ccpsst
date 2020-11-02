# Zip Package

This application automates the creation of the packaged zip file required in order to submit a spark job on the
workbench using the `spark-submit` syntax.

**NOTE** - This application is _only_ for use on a workbench, and only for development. Although the zip will work if
manually deployed to Bedrock, there are Jenkins build and deployment pipelines for Dev/SysTest/Live environments.

## Structure

This application creates a zip file containing all applications under the `app` folder, along with all python PIP
dependencies such as the Data Quality Framework. The structure of the zip file is as follows:

```
    ccpsst.zip
    |--> app
    |--> dq_framework
    |--> jsonschema
     --> xlrd
```

## Command Line Arguments

This creates a zip file with a suitable structure for a spark-submit command. The application accepts the following
command line options:

```
Usage:
    python zip_package.py /
        --environment <ENVIRONMENT> /
        --target-dir <TARGETDIRECTORY> /
        --zip-filename <ZIPFILENAME>

Example PyCharm Parameters:
    --environment dev --target-dir /home/331447/deploy/ --zip-filename ccpsst
```
