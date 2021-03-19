pipeline {

    agent {label 'master'}
    options {
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
        skipDefaultCheckout()
        disableConcurrentBuilds()
    }

    parameters {
        choice(name: 'DEPLOY_ENVIRONMENT', choices: ['dev','sys','uat'], description: 'Please select the target environment for CCPSST deployment')
        string(name: 'ARTEFACT_VERSION', defaultValue: '0.0.1', description: 'Artifactory version to deploy (e.g 1.0.0)')
        string(name: 'ETL_ARTEFACT_VERSION', defaultValue: '1.0.0', description: 'ETL Artifactory version to deploy (e.g 1.0.0)')
        choice(name: 'DEPLOY_HIVE', choices: ['No','Yes'], description: 'Please select \'Yes\' if you want to deploy Hive changes')
        choice(name: 'DEPLOY_HDFS', choices: ['No','Yes'], description: 'Please select \'Yes\' if you want to deploy HDFS changes')
        string(name: 'HIVE_USERNAME', defaultValue: '', description: 'Enter the username that you would like to use for Hive Deploy.')
        password(name: 'HIVE_PASSWORD', defaultValue: '', description: 'Enter the password of the user that you would like to use for Hive Deploy.')
        gitParameter(name: 'RELEASE_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'develop', type: 'PT_BRANCH', sortMode: 'NONE', tagFilter: '*', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0', description: 'Select the CCP-StressTesting branch to deploy the Hive/HDFS scripts', useRepository: '.*CCP-StressTesting')
    }

    environment {
        ANSIBLE_VERSION = "ansible"
        ANSIBLE_VERBOSE = "-v"
        ANSIBLE_DEPLOY_PLAYBOOK = "ansible/hub2/deploy-ccpsst.yml"
        ANSIBLE_DEPLOY_HDFS_PLAYBOOK = "ansible/hub2/deploy-hdfs.yml"
        ANSIBLE_DEPLOY_HIVE_PLAYBOOK = "ansible/hub2/deploy-hive.yml"
    }

    stages {
        stage ('Checking Parameters') {
            steps {
                script {
                    echo "Start Parameter checks."
                    echo "DEPLOY_ENVIRONMENT: ${DEPLOY_ENVIRONMENT}"
                    echo "ARTEFACT_VERSION: ${ARTEFACT_VERSION}"
                    echo "DEPLOY_HIVE: ${DEPLOY_HIVE}"
                    echo "DEPLOY_HDFS: ${DEPLOY_HDFS}"
                    echo "HIVE_USERNAME: ${HIVE_USERNAME}"
                    echo "RELEASE_BRANCH: ${RELEASE_BRANCH}"
                    if(params.DEPLOY_HIVE == 'Yes' && (params.HIVE_USERNAME == '' || params.HIVE_PASSWORD == '')){
        			    error 'Cannot execute the pipeline. Please supply Hive_Username and Hive_Password.'
		            }
		            dh2_host = ""
		            hive_conn = ""
		            keytab = ""
		            sz = ""
		            cz = ""
		            rz =""

                    switch(params.DEPLOY_ENVIRONMENT) {
                      case "dev":
                        dh2_host = "dh2_dev"
                        hive_conn = "dev_hive_connection"
                        keytab = "dev_hadoop_keytab_cmd"
		                sz = "dev_hive_structured_db"
		                cz = "dev_hive_consume_db"
		                rz ="dev_hive_refined_db"
                        break
                      case "sys":
                        dh2_host = "dh2_dev"
                        break
                      case "uat":
                        dh2_host = "dh2_uat"
                        break
                      default:
                        dh2_host = "unknown_deploy_env"
                        break
                    }
                    echo "dh2 host = ${dh2_host}"
                }
            }
        }

        stage ('Git Checkout') {
            steps {
                script {
                    GITSCM_REPO="https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting-Hub2"
                    GIT_BRANCH=params.RELEASE_BRANCH
                    JENKINS_GIT_CREDS_ID = "jen_ll_tfs_artif_conn-boe-creds"
                    git(poll: false, changelog: true, credentialsId: "${JENKINS_GIT_CREDS_ID}", url: "${GITSCM_REPO}", branch: "${GIT_BRANCH}")
                    }
              }
        }

        stage ('Ansible Deploy') {
            steps {
                 ansiblePlaybook(
                    colorized: true,
                    extras: "${ANSIBLE_VERBOSE}",
                    installation: "${ANSIBLE_VERSION}",
                    playbook: "${ANSIBLE_DEPLOY_PLAYBOOK}",
                    extraVars: [
					    dh2_hostname: "${dh2_host}",
					    sz: "${sz}",
					    rz: "${rz}",
					    cz: "${cz}",
					    hive_conn: "${hive_conn}",
					    keytab: "${keytab}"
				    ]
                )
            }
        }

        stage ('Deploy Hive Script') {
            steps {
                 script {
                     if(params.DEPLOY_HIVE == 'Yes') {
                        ansiblePlaybook(
                            colorized: true,
                            extras: "${ANSIBLE_VERBOSE}",
                            installation: "${ANSIBLE_VERSION}",
                            playbook: "${ANSIBLE_DEPLOY_HIVE_PLAYBOOK}",
                            extraVars: [
					            dh2_hostname: "${dh2_host}",
					            hive_conn: "${hive_conn}",
					            keytab: "${keytab}"
				            ]
                        )
                     }
                }
            }
        }

        stage ('Deploy HDFS Script') {
            steps {
                 script {
                     if(params.DEPLOY_HDFS == 'Yes') {
                        ansiblePlaybook(
                            colorized: true,
                            extras: "${ANSIBLE_VERBOSE}",
                            installation: "${ANSIBLE_VERSION}",
                            playbook: "${ANSIBLE_DEPLOY_HDFS_PLAYBOOK}",
                            extraVars: [
					            dh2_hostname: "${dh2_host}"
				            ]
                        )
                     }
                 }
            }
        }

        stage ('Clean Workspace') {
            steps {
                script{
                    echo 'Cleaning workspace'
                    deleteDir()
                }
            }
        }
    }
}