import groovy.json.JsonSlurper

  pipeline {

    agent {
      label 'master'
    }

    environment {
      // Ansible vars
      ANSIBLE_VERSION = "ansible"
      ANSIBLE_BECOME_SUDO = "boedamdev"
      ANSIBLE_VAULT_CREDS_ID = "983da04f-1db5-44aa-b3a4-ff5e4bd6fee5"
      ANSIBLE_VERBOSE = "-v"
      ANSIBLE_INVENTORY = "inventories/hosts"
      ANSIBLE_LIMIT_HOSTS = "bedrock_node"
      ANSIBLE_FORKS = 2
      ANSIBLE_HOST_KEY_CHECKING = false
      ANSIBLE_SETUP_TR_PLAYBOOK = "install-artifact.yml"
	  ANSIBLE_DEPLOY_HIVE_PLAYBOOK = "update-hivedb.yml"
      // Jenkins vars
      JENKINS_SSH_CREDS_ID = "ssh_key"
      
      NEXUS_ARTIFACT_URL = params.Nexus_Artifact_To_Deploy.substring(params.Nexus_Artifact_To_Deploy.indexOf('-> ') + 3)
      NEXUS_ARTIFACT_ID = params.Nexus_Artifact_To_Deploy.substring(0, params.Nexus_Artifact_To_Deploy.indexOf('.zip'))
    }

    options {
      ansiColor('xterm')
      timestamps()
      timeout(time: 30, unit: 'MINUTES')
      skipDefaultCheckout()
      disableConcurrentBuilds()
    }

    parameters {
      choice(name: 'ENVIRONMENT', choices: '\ndev\nsystest\n', description: 'Please select the target environment for deployment')
      choice(name: 'DeployHive', choices: '\nNo\nYes\n', description: 'Deploy Hive Database changes?')
      string(name: 'HIVE_USERNAME', defaultValue: '', description: 'Enter the username that you would like to use for Hive Deploy.')
      password(name: 'HIVE_PASSWORD', defaultValue: '', description: 'Enter the password of the user that you would like to use for Hive Deploy.')
    }
    
	
    stages {
	
	
      stage('Preparation') {
        steps {
          echo 'STAGE: Preparation'
			script {
		   // Exit if invalid parameters
		   if(params.AreYouSure != 'Yes')
		   {
			  error 'Cannot execute the pipeline. You have not selected the AreYouSure option as Yes.'
		   }

		   if(params.ENVIRONMENT == '')
		   {
			  error 'Cannot execute the pipeline. Please select the target environment.'
		   }
		   
		   if(params.Nexus_Artifact_To_Deploy == '')
		   {
			  error 'Cannot execute the pipeline. Please select a valid Nexus Artifact to deploy.'
		   }
		   
		   if(params.DeployHive == 'Yes' && (params.HIVE_USERNAME == '' || params.HIVE_PASSWORD == ''))
		   {
			  error 'Cannot execute the pipeline. Please supply Hive_Username and Hive_Password.'
		   }
		}
        


		wrap([$class: 'BuildUser']) {
            script {
              USER_ID = "${BUILD_USER_ID}"
              JENKINS_GIT_CREDS_ID = "${BUILD_USER_ID}-boe-creds"
            }
          }
          echo "Current user ID ${USER_ID}"
          //deleteDir()
        }
      }

      stage('Git Checkout') {
          steps {
              echo "Stage GIT Checkout"
            script
              {
                GITSCM_REPO="https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting"
                GIT_BRANCH=params.RELEASE_BRANCH
              }
            echo "STAGE: Fetching Source code from branch ${GIT_BRANCH}"
            git(poll: false, changelog: true, credentialsId: "${JENKINS_GIT_CREDS_ID}", url: "${GITSCM_REPO}", branch: "${GIT_BRANCH}")
        }
      }

      stage('Bedrock Scripts Deploy') {
        steps {
          dir('ansible') {
            ansiColor('xterm') {
              ansiblePlaybook(
                colorized: true,
                become: true,
                forks: "${ANSIBLE_FORKS}",
                hostKeyChecking: "${ANSIBLE_HOST_KEY_CHECKING}",
                becomeUser: "${ANSIBLE_BECOME_SUDO}",
                credentialsId: "${JENKINS_SSH_CREDS_ID}",
                extras: "${ANSIBLE_VERBOSE}",
                installation: "${ANSIBLE_VERSION}",
                playbook: "${ANSIBLE_SETUP_TR_PLAYBOOK}",
                inventory: "${ANSIBLE_INVENTORY}",
                limit: "${ANSIBLE_LIMIT_HOSTS}",
                vaultCredentialsId: "${ANSIBLE_VAULT_CREDS_ID}"
              )
            }
          }
        }
      }


      stage('Hive Deploy') {
        
        steps {
        sh 'pwd'

			script {
		   // Exit if invalid parameters
		   if(params.DeployHive == 'Yes')
		   {
			 def releaseConfigStr = readFile "$WORKSPACE/jenkinsfiles/ReleaseConfig.json"
					echo releaseConfigStr
					// def jsonSlurper = new JsonSlurper()
					// def releaseConfigJson = jsonSlurper.parseText(releaseConfigStr)
					// def hiveScripts = releaseConfigJson.hiveScripts.data
					// def hiveScript = hiveScripts[0].toString()
					
					File hiveScriptFile = new File(pwd() + "/hive/cicd_deploy/Hive_DB_Changes.hql")
					def hiveScriptText = hiveScriptFile.text
						
						
						  dir('ansible') {
							ansiColor('xterm') {
							  ansiblePlaybook(
								colorized: true,
								become: true,
								forks: "${ANSIBLE_FORKS}",
								hostKeyChecking: "${ANSIBLE_HOST_KEY_CHECKING}",
								becomeUser: "${ANSIBLE_BECOME_SUDO}",
								credentialsId: "${JENKINS_SSH_CREDS_ID}",
								extras: "${ANSIBLE_VERBOSE}",
								installation: "ansible",
								playbook: "${ANSIBLE_DEPLOY_HIVE_PLAYBOOK}",
								inventory: "${ANSIBLE_INVENTORY}",
								limit: "${ANSIBLE_LIMIT_HOSTS}",
								extraVars: [
									HIVE_SCRIPT_TEXT: hiveScriptText,
									WORKING_DIR: pwd() + '/../'
									]
							  )
							}
						  }

		   }
         }
        }
      }




    stage('Clean Workspace') {
        steps {
            echo "Cleaning Workspace"
            cleanWs()
        }
       }
    }
  }
