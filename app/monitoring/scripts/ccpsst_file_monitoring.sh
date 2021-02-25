#!/bin/bash
# Script Description: This script reads in associated config file and looks for files of a certain age.
# If files are found then email notification sent.

function READ_CONFIG(){
  # config file
  ConfigFileName="/ccpsst_monitoring_config.config"
  ConfigFile="$ConfigFileDirectory$ConfigFileName"
  source $ConfigFile

  #Set according to $Environment
  LOCALFOLDERSTOMONITOR=""
  HDFSFOLDERSTOMONITOR=""
  LOGFOLDERPATH=""
  MINAGEINHOURS=""
  MAXAGEINHOURS=""
  PYTHONPATH=""
  EMAILERPATH=""
  EMAILMESSAGE=""

  printf "Environment = $Environment\r\n"

  case "$Environment" in
      "dev")
           LOCALFOLDERSTOMONITOR="$DEVLOCALFOLDERSTOMONITOR"
           HDFSFOLDERSTOMONITOR="$DEVHDFSFOLDERSTOMONITOR"
           LOGFOLDERPATH="$DEVLOGFOLDERPATH"
           MINAGEINHOURS="$DEVMINAGEINHOURS"
           MAXAGEINHOURS="$DEVMAXAGEINHOURS"
           PYTHONPATH="$DEVPYTHONPATH"
           EMAILERPATH="$DEVEMAILERPATH"
           EMAILMESSAGE="$DEVEMAILMSG"
           ;;
      "sys")
           LOCALFOLDERSTOMONITOR="$SYSLOCALFOLDERSTOMONITOR"
           HDFSFOLDERSTOMONITOR="$SYSHDFSFOLDERSTOMONITOR"
           LOGFOLDERPATH="$SYSLOGFOLDERPATH"
           MINAGEINHOURS="$SYSMINAGEINHOURS"
           MAXAGEINHOURS="$SYSMAXAGEINHOURS"
           PYTHONPATH="$SYSPYTHONPATH"
           EMAILERPATH="$SYSEMAILERPATH"
           EMAILMESSAGE="$SYSEMAILMSG"
           ;;
     "uat")
           LOCALFOLDERSTOMONITOR="$UATLOCALFOLDERSTOMONITOR"
           HDFSFOLDERSTOMONITOR="$UATHDFSFOLDERSTOMONITOR"
           LOGFOLDERPATH="$UATLOGFOLDERPATH"
           MINAGEINHOURS="$UATMINAGEINHOURS"
           MAXAGEINHOURS="$UATMAXAGEINHOURS"
           PYTHONPATH="$UATPYTHONPATH"
           EMAILERPATH="$UATEMAILERPATH"
           EMAILMESSAGE="$UATEMAILMSG"
           ;;
	   "live")
           LOCALFOLDERSTOMONITOR="$LIVELOCALFOLDERSTOMONITOR"
           HDFSFOLDERSTOMONITOR="$LIVEHDFSFOLDERSTOMONITOR"
           LOGFOLDERPATH="$LIVELOGFOLDERPATH"
           MINAGEINHOURS="$LIVEMINAGEINHOURS"
           MAXAGEINHOURS="$LIVEMAXAGEINHOURS"
           PYTHONPATH="$LIVEPYTHONPATH"
           EMAILERPATH="$LIVEEMAILERPATH"
           EMAILMESSAGE="$LIVEEMAILMSG"
           ;;
       *)
           printf "Unknown environment, so exiting.\r\n"
		   exit 1
           ;;
  esac
}
function READ_LOG(){

   # Create the Log folder, if it doesn't exist already
   mkdir -p $LOGFOLDERPATH

   # The name of the logging file.
   ScriptLogName="CCPSSTMonitoring$DateTimeNow.log"

   ScriptLog="$LOGFOLDERPATH$ScriptLogName"

   # Create the logging file, if it doesnt already exist.
   touch $ScriptLog
   LOG_INFO "log file is $ScriptLog"
   LOG_INFO "Log file is successfully created."
}

function FIND_FILES_STUCK(){

   LOG_INFO "Begin - check local lz folders and HDFS folders."
   CountOfLocalFilesStuck=0
   DateRangeStart=$(date -d "$MAXAGEINHOURS hours ago" "+%Y-%m-%d %H:%M:%S" )
   DateRangeEnd=$(date -d "$MINAGEINHOURS hours ago" "+%Y-%m-%d %H:%M:%S" )
   LOG_INFO "Look for files in local LZ folders in date range $DateRangeStart to $DateRangeEnd"

   # Reading comma separated list of files from config file in variable FoldersToMonitor
   IFS=',' read -ra FoldersToMonitor <<< $LOCALFOLDERSTOMONITOR
   for current_folder in ${FoldersToMonitor[@]}
   do
      if [ -e $current_folder ]; then
	     # Count of files stuck in the folder in the date range specified
		 CountOfLocalFilesStuck=$(find $current_folder -newermt "$DateRangeStart" ! -newermt "$DateRangeEnd" -type f | wc -l)

         if [ $CountOfLocalFilesStuck -eq 0 ]; then
			LOG_INFO "Zero files stuck in $current_folder"
         else
			# Similar command to above to list out the files in the date range.
			LOG_INFO "List of files stuck in $current_folder in date range $DateRangeStart to $DateRangeEnd:\r\n$(find $current_folder -newermt "$DateRangeStart" ! -newermt "$DateRangeEnd" -type f)"
            LocalFilesStuck=1
         fi
      fi
   done

   LOG_INFO "End of LZ folder check."

   LOG_INFO "Start of HDFS folder check."
   CountOfHDFSFilesStuck=0
   LOG_INFO "Look for files in HDFS folders in date range $DateRangeStart to $DateRangeEnd"

   # Read in list of HDFS folders to check.
   IFS=',' read -ra FoldersToMonitor <<< $HDFSFOLDERSTOMONITOR
   for current_folder in ${FoldersToMonitor[@]}
   do
	  # List of files and details
	  while read f;do
         # Gets name of file
		 file=$(echo $f | awk '{print $8}')

		 # Gets timestamp part of file detail
         datePartOfFileTimestamp=$(echo $f | awk '{print $6}')
         timePartOfFileTimestamp=$(echo $f | awk '{print $7}')
         timestamp=$(echo $datePartOfFileTimestamp' '$timePartOfFileTimestamp)

         timestamp_formatted=$(date -d "$timestamp" +'%Y-%m-%d %H:%M:%S')
         timeNow=$(date '+%Y-%m-%d %H:%M:%S')

		 # Convert 2 timestamp, file timestamp and datetime now into seconds
         dt1=$(date --date="$timestamp_formatted" +%s)
         dt2=$(date --date="$timeNow" +%s)

		 # Compute the difference in dates in seconds
         let "tDiff=$dt2-$dt1"
         # Compute the approximate hour difference
         let "hDiff=$tDiff/3600"

		 # Flag the file if in the date range
		 if [ "$hDiff" -ge $MINAGEINHOURS ] && [ "$hDiff" -lt $MAXAGEINHOURS ]; then
		    CountOfHDFSFilesStuck=$[CountOfHDFSFilesStuck+1]
		    printf "%s$file (Timestamp : $timestamp_formatted. File age: $hDiff hours.)\r\n">>$ScriptLog
		 fi

	  done < <(hdfs dfs -ls -R $current_folder | grep "^-") # Pipe moved here to retrieve the value of counter variable CountOfHDFSFilesStuck outside of While do ; loop
   done

   if [ $[CountOfHDFSFilesStuck] -eq 0 ]; then
	   LOG_INFO "%Zero files stuck in HDFS folders in date range"
   else
       LOG_INFO "Total number of HDFS files stuck = $CountOfHDFSFilesStuck"
	   HDFSFilesStuck=1
   fi

   LOG_INFO "End of HDFS folder check."
}
function SEND_EMAIL(){

   LOG_INFO "Sending email..."
   Attachment=$ScriptLog
   python -c "import sys; sys.path.insert(0, '$EMAILERPATH'); import ccpsst_email_builder as emailer; emailer.exit_with_ccpsst_notification(message='$EMAILMESSAGE', sender='$EmailSender', recipient='$TechEmailRecipients', env='$Environment', dataset_name='N/A: MONITORING', stage='FILE MONITORING', zip_file_name='N/A: MONITORING', file_attachment='$Attachment');"
   LOG_INFO "Email sent to: $TechEmailRecipients"

}
## Logging function to save the given first argument to be inserted as the message.
## These functions are seperated by thier level - info, debug and error.
function LOG_INFO(){

   # First argument given to function, which is the specific logging message.
   local Message="$1"

   # Get current date and time when this function is executed to log timestamp.
   DateTime=`date '+%d/%m/%Y %H:%M:%S.%N'`

   # Append timestamp and logging message into the log file.
   printf "[$DateTime] [INFO]  $Message \r\n" >>$ScriptLog
}

function LOG_DEBUG(){

   # This will return has success/do nothing if debug mode is off, stopping the logging of debug messages.
   if [ $DebugMode -eq 0 ]
   then
      return 0
   fi
   local Message="$1"
   DateTime=`date '+%d/%m/%Y %H:%M:%S.%N'`
   printf "[$DateTime] [DEBUG]  $Message \r\n" >> $ScriptLog
}

# Debug mode: 1 = debugging mode & 0 = standard mode (LOGGING).
DebugMode=1

# Get current date and time when this function is executed to log timestamp.
DateTimeNow=$(date '+%Y%m%d_%H%M%S')

# Set python path so can call custom python modules
export PYTHONPATH="${PYTHONPATH}:${PYTHONPATH}"

#Variable set to 1 if files are stuck
LocalFilesStuck=0
HDFSFilesStuck=0

# Extract the arguments given for this shell script.
# Explanations of each argument given inline in code below.


while getopts "c:s:r:z:p:l:e:" opt; do
   case $opt in
      # For the c  argument, store the given param into the variable ConfigFileDirectory.
      c) ConfigFileDirectory="$OPTARG"
      ;;
      s) # The sender of the email notification - e.g. tr.donotreply@ingestions.com
         EmailSender="$OPTARG"
      ;;
      r) # The technology people who need to recieve the email, delimited email addresses
         TechEmailRecipients="$OPTARG"
      ;;
      e) # The environment in which the code runs - DEV/SYSTEST/UAT?
         Environment="${OPTARG,,}"
      ;;
      # if an argument given doesnt exist in the list, exit and dont run.
      \?) # Exiting with code 1 shows that the script exited due to an error, unsuccessful execution.
         exit 1
      ;;

      # No input given for valid argument.
      :) exit 1
      ;;
   esac

done

# main processing flow here
READ_CONFIG
READ_LOG
FIND_FILES_STUCK
if [ $LocalFilesStuck -eq 1 ] || [ $HDFSFilesStuck -eq 1 ]; then
    SEND_EMAIL
fi
