#!/bin/bash

# TITLE: Pre ingestion script
# DESCRIPTION: Runs the python pre ingestion code to extract the contents of the Zip  and rename the XML file extracted

USAGE="Usage: $0 -i input_file -j json_config -p python_script_location -o output_path -r recipient_email -s sender_email -b python_path -l log_location -e environment -d dependency"
NUMBER_OF_ARGUMENTS=26

if [ $# != ${NUMBER_OF_ARGUMENTS} ]; then
  echo "${USAGE}"
  exit 1;
fi

while getopts i:j:p:x:m:r:s:b:l:y:z:e:d: option; do
    case "${option}" in
        i)
          input_file=${OPTARG}
          ;;
        j)
          json_config=${OPTARG}
          ;;
        p)
          python_script_location=${OPTARG}
          ;;
        x)
          xml_output_path=${OPTARG}
          ;;
        m)
          manifest_output_path=${OPTARG}
          ;;
        r)
          recipient_email=${OPTARG}
          ;;
        s)
          sender_email=${OPTARG}
          ;;
         b)
          python_path=${OPTARG}
          ;;
         l)
          log_location=${OPTARG}
          ;;
         y)
          xml_hdfs_path=${OPTARG}
          ;;
         z)
          manifest_hdfs_path=${OPTARG}
          ;;
	       e)
          environment=${OPTARG}
          ;;
         d)
          dependency=${OPTARG}
          ;;

        *)
        echo "error, arguments received $*"
        ;;
    esac
done
if [ "{environment}" = "uat" ]
then
  kinit -kt /etc/security/keytabs/zdp-one-i7f025.headless.keytab zdp-one-i7f025@DH.BOE.BANKOFENGLAND.CO.UK
elsif
[ "{environment}" = "liv" ]
then
  kinit -kt /etc/security/keytabs/zdp-one-s638b8.headless.keytab zdp-one-s638b8@DH.BOE.BANKOFENGLAND.CO.UK
fi

export PYTHONPATH="${python_path}:${PYTHONPATH}:${dependency}"
python ${python_script_location} --input-file ${input_file} --json-config ${json_config} --xml-output-path ${xml_output_path} --manifest-output-path ${manifest_output_path} --sender-email ${sender_email} --recipient-email ${recipient_email} --log-location ${log_location} --xml-hdfs-path ${xml_hdfs_path} --manifest-hdfs-path ${manifest_hdfs_path} --env ${environment}
