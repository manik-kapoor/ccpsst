def artifactory_server = Artifactory.server "binarycentral"
def rtPip = Artifactory.newPipBuild()
def buildInfo = Artifactory.newBuildInfo()                


pipeline {
    agent any 
    options {
        ansiColor('xterm')
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
        skipDefaultCheckout()
        disableConcurrentBuilds()  
    }
    
    parameters {
        gitParameter(name: 'RELEASE_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'develop', type: 'PT_BRANCH', sortMode: 'NONE', tagFilter: '*', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0', description: 'Select the CCP-StressTesting branch to build and publish the artifact against')
        choice(name: 'RELEASE', choices: 'patch\nminor\nmajor\ndev-test', description: 'Choose type of version update for the build.')
    }
  
    stages{
        stage ('Git Checkout'){
            steps {
                script {
                    GITSCM_REPO="https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting-Hub2"
                    GIT_BRANCH=params.RELEASE_BRANCH
                    JENKINS_GIT_CREDS_ID = "jen_ul_tfs_artif_conn-boe-creds"
                    git(poll: false, changelog: true, credentialsId: "${JENKINS_GIT_CREDS_ID}", url: "${GITSCM_REPO}", branch: "${GIT_BRANCH}")
                    }
              }
        }
        
        stage ('Artifactory Configuration') {
            steps {
                script{
                    rtPip.resolver repo: 'boe-pypi-virtenv-repo', server: artifactory_server
                }
            }
        }
        
        stage ('Install dependencies') {
            steps {
                script{
                    withPythonEnv('python') {
                        rtPip.install buildInfo: buildInfo, args: "-r requirements.txt --no-deps --trusted-host binarycentral"
                    }
                }
            }
        }
        
        stage('Bump Version') {
            steps {
                script{
                    if (params.RELEASE != 'dev-test') {
                        withPythonEnv('python') {
                            sh 'bumpversion ${RELEASE} --allow-dirty'
                        }
                    }
                }
            }
        }
        
        stage ('Build Package') {
            steps {
                script{
                    withPythonEnv('python') {
                        sh 'python setup.py sdist bdist_egg'
                    }         
                }
            }
        }
        
        stage ('Upload package') {
            steps {
                script {
        	        artifactory_server.upload buildInfo: buildInfo, spec: """{
		            	"files": [
		                	{
		                    	"pattern": "dist/",
		                    	"target": "boe-pypi-local-repo"
		                	}
		            		]
		        	}"""
                }
            }
        }
        
        stage ('Publish build info') {
            steps {
                script {
                    artifactory_server.publishBuildInfo buildInfo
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
