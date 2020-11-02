import groovy.json.JsonSlurper

// Nexus
def gitRepositoryName = 'CCP-SST'
def NEXUS_VERSION = "nexus3"
def NEXUS_PROTO = "https"

// The Nexus URL "WITHOUT" the protocol e.g "https"
def NEXUS_URL = "aim-ll-nop01.boe.bankofengland.co.uk"
def NEXUS_PKG_VERSION = "1.0.0"
def artifactId = gitRepositoryName + '_'  + params.RELEASE_BRANCH.replace('origin/','') + '_${BUILD_NUMBER}'
def artifactFileName = artifactId + '.zip'
artifactFileName = artifactFileName.replace('/','_')

def JENKINS_NEXUS_CREDS_ID = "329233"
def GITSCM_POLL = false
def GITSCM_CHANGELOG = true

def CCPSST_DIRECTORY = "CCP-StressTesting"
def DQ_DIRECTORY = "dq_framework"

pipeline {
  agent {
    label {
      label "workbench"
    }
  }

  options {
    ansiColor('xterm')
    // show timestamps in console log
    timestamps()
    // Set a timeout of 30 mins for this job
    timeout(time: 30, unit: 'MINUTES')
    // Disallow builds to run concurrently
    disableConcurrentBuilds()
  }

  parameters {
    string(name: 'GITSCM_REPO', defaultValue: 'https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/CCP-StressTesting/_git/CCP-StressTesting', description: 'CCP-StressTesting GIT Repository')
    string(name: 'GITSCM_DQ_REPO', defaultValue: 'https://almplatform.boe.bankofengland.co.uk/tfs/TechnologyCollection/DAM_ETL_Framework/_git/dq_framework/', description: 'dq_framework GIT Repository')
    string(name: 'PACKAGE_REPO', defaultValue: 'CCP-SST', description: 'Package repository within Nexus')
    gitParameter(name: 'RELEASE_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'master', type: 'PT_BRANCH',
    sortMode: 'DESCENDING_SMART', tagFilter: 'NONE', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0',
    description: 'Select the CCP-StressTesting branch to build and publish the artifact against',
    useRepository: '.*CCP-StressTesting')
    gitParameter(name: 'DQ_BRANCH', branchFilter: 'origin/(.*)', defaultValue: 'master', type: 'PT_BRANCH',
    sortMode: 'DESCENDING_SMART', tagFilter: 'NONE', selectedValue: 'NONE', quickFilterEnabled: false, listSize: '0',
    description: 'Select the dq_framework branch to build and publish the artifact against',
    useRepository: '.*dq_framework')
  }

  // For display purposes
  stages {
    stage('Preparation') {
      steps {
        echo 'STAGE: Preparation'
        // Exposing 6 digit current build user ID as ENV Variable
        wrap([$class: 'BuildUser']) {
          script {
            // hardcoding so periodic builds work
            USER_ID = "329233"
            // hardcoding so periodic builds work
            JENKINS_GIT_CREDS_ID = "329233-boe-creds"
            // To be replaced by Artifactory once migrated to new Jenkins service
            JENKINS_NEXUS_CREDS_ID = "329233-boe-creds"
          }
        }
        echo "Current user ID ${USER_ID}"
        deleteDir()
      }
    }

    stage('Git Checkout') {
      failFast false
      steps {
        sh 'mkdir -p "' + CCPSST_DIRECTORY + '"'
        sh 'mkdir -p "' + DQ_DIRECTORY + '"'
        dir(CCPSST_DIRECTORY) {
            retry(2) {
              echo 'STAGE: Fetch CCP-StressTesting source code'
              echo 'Fetching Branch: ' + params.RELEASE_BRANCH.replace('origin/','')
              git(poll: GITSCM_POLL, changelog: GITSCM_CHANGELOG, credentialsId: "${JENKINS_GIT_CREDS_ID}",
              url: "${GITSCM_REPO}", branch: params.RELEASE_BRANCH.replace('origin/',''))
            }
        }
        dir(DQ_DIRECTORY) {
            retry(2) {
              echo 'STAGE: Fetch dq-framework source code'
                echo 'Fetching Branch: ' + params.DQ_BRANCH.replace('origin/','')
                git(poll: GITSCM_POLL, changelog: GITSCM_CHANGELOG, credentialsId: "${JENKINS_GIT_CREDS_ID}",
                url: GITSCM_DQ_REPO, branch: params.DQ_BRANCH.replace('origin/',''))
            }
        }
      }
    }

    stage('package') {
      steps {
        withPythonEnv('python') {
          script {
            echo 'STAGE: package artefacts'

            sh 'pwd'
            sh 'mkdir -p Output/{Bedrock,Hive,HDFS,Bash}'
            ///sh 'cp -r Source/zaloni Output/Bedrock'
            def releaseConfigStr = readFile "$WORKSPACE/$CCPSST_DIRECTORY/jenkinsfiles/ReleaseConfig.json"
            // Output what is stored
            echo releaseConfigStr
            def jsonSlurper = new JsonSlurper()
            def releaseConfigJson = jsonSlurper.parseText(releaseConfigStr)
            // folders to copy in temp location to Zip together
            def bedrockFolders = releaseConfigJson.bedrockFolders.data
            def hiveScripts = releaseConfigJson.hiveScripts.data
            def hdfsScripts = releaseConfigJson.hdfsBashScripts.data
            def bashScripts = releaseConfigJson.bashScripts.data

            def app_present = 0

            releaseConfigJson = null
            jsonSlurper = null

            // loop all folders and add it to the temporary Output directory before compressing
            for (bedrockFolder in bedrockFolders) {
              // Add to the Temp folder
              // Shell command to copy in Output bedrockFolder
              echo 'Executing: sh cp -vr "' + bedrockFolder + '" Output/Bedrock'
              sh 'cp -vr "' + bedrockFolder + '" Output/Bedrock'
              echo 'Finished Executing: sh cp -vr "' + bedrockFolder + '" Output/Bedrock'
              if (bedrockFolder == 'app') {
                app_present = 1
              }
              bedrockFolder = null
            }
            for (hiveScript in hiveScripts) {
              // Add to the Temp folder
              // Shell command to copy in Output hiveScripts Scripts
              echo 'Executing: sh cp -v "' + hiveScript + '" Output/Hive'
              sh 'cp -v "' + hiveScript + '" Output/Hive/'
            }
            for (hdfsScript in hdfsScripts) {
              // Add to the Temp folder
              // Shell command to copy in Output hdfsScripts Folder
              echo 'Executing: sh cp -vr "' + hdfsScript + '" Output/HDFS'
              sh 'cp -v "' + hdfsScript + '" Output/HDFS/'
            }
            for (bashScript in bashScripts) {
              // Add to the Temp folder
              // Shell command to copy in Output bashScripts Folder
              echo 'Executing: sh cp -vr "' +  bashScript + '" Output/Bash'
              sh 'cp -v "' +  bashScript + '" Output/Bash/'
            }

            //echo releaseConfigJson.projectName
            bedrockFolders = null
            hiveScripts = null
            hdfsScripts = null
            bashScripts = null

            // Install and package dependencies
            sh '''
              DQ_REQUIREMENTS=''' + DQ_DIRECTORY + '''/requirements.txt
              pip install -r $DQ_REQUIREMENTS -t dependencies

              CCPSST_REQUIREMENTS=''' + CCPSST_DIRECTORY + '''/requirements.txt
              pip install -r $CCPSST_REQUIREMENTS -t dependencies

              python ''' + CCPSST_DIRECTORY + '''/jenkinsfiles/package_dependencies.py --requirements $DQ_REQUIREMENTS,$CCPSST_REQUIREMENTS --libraries_dir dependencies --output_path Output/Bedrock
              find ./Output -iregex '.*\\.\\(py\\|sh\\|txt\\)\$' | xargs dos2unix
              zip -r ''' + artifactFileName + ''' Output
              '''
          }
        }
      }
    }

    stage('Upload') {
      steps {
        echo 'STAGE: Upload Artifacts'
        nexusArtifactUploader artifacts: [[artifactId:artifactId, classifier: '', file: artifactFileName, type: 'zip']],
          credentialsId: "${JENKINS_GIT_CREDS_ID}",
          groupId: gitRepositoryName + '.'  + params.RELEASE_BRANCH.replace('origin/',''),
          nexusUrl: "${NEXUS_URL}",
          nexusVersion: "${NEXUS_VERSION}",
          protocol: "${NEXUS_PROTO}",
          repository: gitRepositoryName,
          version: "${NEXUS_PKG_VERSION}"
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