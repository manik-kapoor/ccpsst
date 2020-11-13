
## Overview

CI/CD is a way of developing software in which a developer is able to release updates at any time in a sustainable way. It allows to shorten the amount of time
of the Software Development Lifecycle and reduces the chances of deploying any code changes that could break the current build.

A typical CI/CD pipeline includes the following steps:

1. Run Unit and Integration Tests stage
2. Build stage
3. Deploy stage

For the CCPSST project - at the moment - we use Jenkins for the build and deployment steps mentioned above by running the following pipelines:

```
Dh2_CCPSST_Build
Dh2_CCPSST_Deploy
```
Besides Jenkins, we use Artifactory as the repository manager and Ansible for the deployment across the different environments.

## Pre-requisites to start using Jenkins

1. Creation of a user to access Jenkins
2. Access to run the pipelines created on the Jenkins CCPSST Workspace
3. Access to the CCPSST Repository on Azure DevOps

## CCPSST -  Jenkins Pipelines

### Build

The Build process happens when the Jenkins Pipeline **Dh2_CCPSST_Build** is triggered.

The main task of this pipeline is to package the code in an egg (python distribution package) file and upload it to Artifactory. The package definition is configured in the ```setup.py``` file where we specify the all the scripts to be included and any dependencies that the application will require to run.

The build process also uses a python package *bumpversion* to increment the versions of the package by selecting the options "Patch", "Minor" and "Major". Bumpversion will then look at the current version in ```.bumpversion``` config file and
will update the ```setup.py``` accordingly. For example, if the current version is 0.0.1 and we select patch, than a new artefact will be uploaded to Artifactory as 0.0.2.
If "Minor" is selected, then it will be 0.1.0 and finally if "Major" is selected it will be 1.0.0.

A possible approach to decide which version to use on a build process can be the following:

1. If it's the implementation of a user story or a change request, it should be a Minor version.
2. If it's a bug fix, it should be a Patch
3. If it's an entirely new release (let's say a Go-Live) it should be a Major.

For development purposes, it might not be necessary to increment the version. For that particular case, an option "dev-test" can be select which will skip the bumpversion step. 

### Deploy

1. The Deployment process happens when the Jenkins Pipeline **Dh2_CCPSST_Deploy_Dev** is triggered.

The main task of this pipeline is to run the following Ansible playbook:
[ansible/hub2/deploy-ccpsst.yml](../../ansible/hub2/deploy-ccpsst.yml)

This playbook will be responsible to fetch the corresponding version from Artifactory to be deployed and will make it available in the deployment path.

2. To deploy Hive scripts (for example creating a new table on Hive) it's possible to edit the file [cicd/hub2/hive_deploy.hql](../../cicd/hub2/hive_deploy.hql). When running the pipeline, simply
select the option "Deploy Hive Script", the corresponding branch that you want to be deployed and input your Hub credentials.

3. The same can be done to make any changes on HDFS (for example creating a new folder). In this case, you'll need to update the file [cicd/hub2/hdfs_deploy.sh](../../cicd/hub2/hdfs_deploy.sh) instead
and select the option "Deploy HDFS Script".


## Known limitations

**1.** At the moment we need to manually type the right version to be deployed. Unlike Jenkins on Hub1, there is no "Extensible choice" plugin available yet. This plugin allows to programmatically (using Groovy) define a
list of options. For example on Hub1 this script would send a GET request to Nexus to get the list of available artefacts to be deployed which would then be available to the user as a drop down list.

**2.** Whenever we are ready to merge into the develop branch, we'll need manually update the version in the [.bumpversion.cfg](../../.bumpversion.cfg) file to match the latest version available on Artifactory so that bumpversion can increment
the version accordingly. Otherwise, the new artefact will still be uploaded but will overwrite the one already available.

A solution commonly used is to do a commit/push in the end of the Jenkins Pipeline. This way, the changes made to the version number made by bumpversion will be added to the git repository and there will
be no need to manually change it.

## Resources

### Jenkins

* For more information about Jenkins see the official [Jenkins Documentation](https://jenkins.io)

### Ansible

* For more information about Ansible see the official [Ansible Documentation](https://ansible.com)

### Artifactory

* For more information about Artifactory see the official [Artifactory Documentation](https://jfrog.com/artifactory)
