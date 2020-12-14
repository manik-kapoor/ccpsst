pipeline {
    agent {
        label {
          label "DeveloperVM"
        }
    }
    
    environment {
        PYTHONPATH="/usr/hdp/3.1.4.0-315/spark2/python/:/usr/hdp/3.1.4.0-315/spark2/python/lib/py4j-0.10.7-src.zip:/usr/hdp/3.1.4.0-315/hive_warehouse_connector/pyspark_hwc-1.0.0.3.1.4.0-315.zip"
    }
    
    options {
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
        skipDefaultCheckout()
        disableConcurrentBuilds()  
    }

    parameters {
        gitParameter(name: 'RELEASE_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'develop', type: 'PT_BRANCH', sortMode: 'NONE', tagFilter: '*', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0', description: 'Select the CCP-StressTesting branch to build and publish the artifact against')
    }
  
    stages{
        stage ('Git Checkout'){
            steps {
                script {
                    GITSCM_REPO="https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting-Hub2"
                    GIT_BRANCH=params.RELEASE_BRANCH
                    JENKINS_GIT_CREDS_ID = "jen_ll_tfs_artif_conn-boe-creds"
                    git(poll: false, changelog: true, credentialsId: "${JENKINS_GIT_CREDS_ID}", url: "${GITSCM_REPO}", branch: "${GIT_BRANCH}")
                }
            }
        }
        
        stage ('Run unit tests') {
            steps {
                script{
                    sh 'python -m pytest tests/unit'
                }
            }
        }
        
        stage ('Run functional tests') {
            steps {
                script{
                    sh 'python -m pytest tests/functional'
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