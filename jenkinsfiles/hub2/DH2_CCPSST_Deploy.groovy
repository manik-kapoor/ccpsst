pipeline {

    agent any
    options {
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
        skipDefaultCheckout()
        disableConcurrentBuilds()
    }

    parameters {
        choice(name: 'DEPLOY_ENVIRONMENT', choices: ['dev','systest','uat'], description: 'Please select the target environment for deployment')
        string(name: 'ARTEFACT_VERSION', defaultValue: '0.0.2', description: 'Artifactory version to deploy (e.g 1.0.0)')
        choice(name: 'DEPLOY_HIVE', choices: ['No','Yes'], description: 'Please select \'Yes\' if you want to deploy Hive changes')
        choice(name: 'DEPLOY_HDFS', choices: ['No','Yes'], description: 'Please select \'Yes\' if you want to deploy HDFS changes')
        string(name: 'HIVE_USERNAME', defaultValue: '', description: 'Enter the username that you would like to use for Hive Deploy.')
        password(name: 'HIVE_PASSWORD', defaultValue: '', description: 'Enter the password of the user that you would like to use for Hive Deploy.')
        gitParameter(name: 'RELEASE_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'develop', type: 'PT_BRANCH', sortMode: 'NONE', tagFilter: '*', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0', description: 'Select the CCP-StressTesting branch to deploy the Hive/HDFS scripts', useRepository: '.*CCP-StressTesting')
    }

    environment {
        ANSIBLE_VERSION = "ansible"
        ANSIBLE_BECOME_SUDO = "zdp-one-i7f025"
        ANSIBLE_VERBOSE = "-v"
        ANSIBLE_LIMIT_HOSTS = "cli0001"
        ANSIBLE_HOST_KEY_CHECKING = false
        ANSIBLE_DEPLOY_PLAYBOOK = "ansible/hub2/deploy-ccpsst.yml"
        ANSIBLE_DEPLOY_HDFS_PLAYBOOK = "ansible/hub2/deploy-hdfs.yml"
        ANSIBLE_DEPLOY_HIVE_PLAYBOOK = "ansible/hub2/deploy-hive.yml"
    }

    stages {
        stage ('Checking Parameters') {
            steps {
                script {
                    if(params.DEPLOY_HIVE == 'Yes' && (params.HIVE_USERNAME == '' || params.HIVE_PASSWORD == '')){
        			    error 'Cannot execute the pipeline. Please supply Hive_Username and Hive_Password.'
		            }
                }
            }
        }

        stage ('Git Checkout') {
            steps {
                script {
                    GITSCM_REPO="https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting"
                    GIT_BRANCH=params.RELEASE_BRANCH
                    JENKINS_GIT_CREDS_ID = "jen_ul_tfs_artif_conn-boe-creds"
                    git(poll: false, changelog: true, credentialsId: "${JENKINS_GIT_CREDS_ID}", url: "${GITSCM_REPO}", branch: "${GIT_BRANCH}")
                    }
              }
        }

        stage ('Ansible Deploy') {
            steps {
                 ansiblePlaybook(
                    colorized: true,
                    become: true,
                    becomeUser: "${ANSIBLE_BECOME_SUDO}",
                    extras: "${ANSIBLE_VERBOSE}",
                    installation: "${ANSIBLE_VERSION}",
                    playbook: "${ANSIBLE_DEPLOY_PLAYBOOK}"
                )
            }
        }

        stage ('Deploy Hive Script') {
            steps {
                 script {
                     if(params.DEPLOY_HIVE == 'Yes') {
                        ansiblePlaybook(
                            colorized: true,
                            become: true,
                            becomeUser: "${ANSIBLE_BECOME_SUDO}",
                            extras: "${ANSIBLE_VERBOSE}",
                            installation: "${ANSIBLE_VERSION}",
                            playbook: "${ANSIBLE_DEPLOY_HIVE_PLAYBOOK}"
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
                            become: true,
                            becomeUser: "${ANSIBLE_BECOME_SUDO}",
                            extras: "${ANSIBLE_VERBOSE}",
                            installation: "${ANSIBLE_VERSION}",
                            playbook: "${ANSIBLE_DEPLOY_HDFS_PLAYBOOK}"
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
