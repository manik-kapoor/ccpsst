#!/bin/bash

# On cloud dev vms it is not possible to run all tests through PyCharm as Spark sessions are not fully shut down
# before next one starts, so this script can be used instead where each test file is run in a totally separate python process.
# To run script from command line do following:
# a) cd to top level folder where your project is e.g. cd ~/git/data_eng_etl_framework
# b) to run all tests can then do tests/run_all_tests.sh
# Note: May need to run a "chmod +x run_all_tests.sh" to enable script to be executed
# Script also takes optional arguments -f and -v
# -f is the test folder to run for which will default to top level tests folder if not provided
# e.g. to just run functional tests do tests/run_all_tests.sh -f tests/functional
# -v is the venv_path where the conda env is for running tests will default to standard name for venv if not provided

# Note - script currently only supported to run on cloud dev vms as on-prem dev vms are due to be decommissioned.
# With on-prem dev vms can run all tests through PyCharm directly

# Set default values for test folder to run for and the venv name
folder=tests
venv_name=py3_10_conda_venv

# Override defaults if alternative parameters provided
while getopts "f:v:" opt; do
    case $opt in
        f) folder="$OPTARG"
        ;;
        v) venv_name="$OPTARG"
        ;;
    esac
done

echo "folder to run tests on: $folder"
echo "venv_name: $venv_name"

# Set up environment
source /etc/profile.d/conda.sh
conda activate $venv_name
export PYTHONPATH="/opt/cloudera/parcels/CDH/lib/spark/python:/opt/cloudera/parcels/CDH/lib/spark/python/lib/py4j-0.10.7-src.zip:/opt/cloudera/parcels/CDH/lib/hive_warehouse_connector/pyspark_hwc.zip"

# Initialize log files
output_log=~/pytest_full_output.log
summary_log=~/pytest_summary.log
rm $output_log
rm $summary_log

# Colour settings for terminal output
red=`tput setaf 1`
green=`tput setaf 2`
cyan=`tput setaf 6`
reset=`tput sgr0`

# Get test count
test_total_count=$(find $folder -type f -name 'test*.py' -exec grep -e 'def test_' '{}' \; | wc -l)
echo "${cyan}Total number of tests found in $folder is $test_total_count${reset}" |& tee -a $output_log

# Run tests
shopt -s globstar
for i in $folder/**/test_*.py; do
    echo "START TEST $(TZ='GB' date '+%Y-%m-%d_%H:%M:%S'): $i" |& tee -a $output_log
    python -m pytest -v $i |& tee -a $output_log
    echo "END TEST   $(TZ='GB' date '+%Y-%m-%d_%H:%M:%S'): $i" |& tee -a $output_log
    echo "" |& tee -a $output_log
    passed_count=$(grep -c "PASSED" $output_log)
    failed_count=$(grep -c "FAILED" $output_log)
    error_count=$(grep -cF "ERROR [" $output_log)
    (( test_run_progress = ( passed_count + failed_count + error_count ) ))
    echo "${cyan}Tests run so far: $test_run_progress out of $test_total_count${reset}" |& tee -a $output_log
    if (( $passed_count > 0 )); then
        echo "${green}$passed_count tests passed so far${reset}" |& tee -a $output_log
    fi
    if (( $failed_count > 0 )); then
        echo "${red}$failed_count tests failed so far${reset}" |& tee -a $output_log
    fi
    if (( $error_count > 0 )); then
        echo "${red}$error_count tests in error so far${reset}" |& tee -a $output_log
    fi
    echo "" |& tee -a $output_log
done

# Parse output log to count passed and failed tests
passed_count=$(grep -c "PASSED" $output_log)
failed_count=$(grep -c "FAILED" $output_log)
error_count=$(grep -cF "ERROR [" $output_log)

# Reconcile tests run against expected number
(( missing_count = (test_total_count - passed_count - failed_count - error_count) ))

# Write summary to log file
echo "" |& tee -a $summary_log
echo "**** SUMMARY OUTPUT ****" |& tee -a $summary_log
if (( $passed_count > 0 )); then
    echo "**** List of tests passed: ****" |& tee -a $summary_log
    grep "PASSED" $output_log |& tee -a $summary_log
fi
if (( $failed_count > 0 )); then
    echo "**** List of tests failed: ****" |& tee -a $summary_log
    grep "FAILED" $output_log |& tee -a $summary_log
fi
if (( $error_count > 0 )); then
    echo "**** List of tests in error: ****" |& tee -a $summary_log
    grep -F "ERROR [" $output_log |& tee -a $summary_log
fi
echo "" |& tee -a $summary_log

if [ $passed_count -eq $test_total_count ] && [ $failed_count -eq 0 ] && [ $error_count -eq 0 ]
	  then
		    echo "${green}$passed_count tests passed, $failed_count tests failed. $error_count tests in error.${reset}" |& tee -a $summary_log
        echo "${green}$missing_count not run tests${reset}" |& tee -a $summary_log
		else
		    echo "${red}$passed_count tests passed, $failed_count tests failed. $error_count tests in error.${reset}" |& tee -a $summary_log
        echo "${red}$missing_count not run tests${reset}" |& tee -a $summary_log
fi

conda deactivate