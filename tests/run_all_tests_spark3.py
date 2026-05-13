import os
import subprocess
import sys
import datetime
import argparse
import getpass

red = "\033[31m"
green = "\033[32m"
cyan = "\033[36m"
reset = "\033[0m"
OUTPUT_LOG = os.path.expanduser("~/pytest_spark3_output.log")

"""
This script can be used to run the total test suite using Spark 3, each test file is run in a totally separate
python process.
This script ensures our tests are run using Spark 3 by overriding the default Spark 2 PythonPath using the Spark 3
defined PythonPath and setting the SPARK_HOME to 'Spark 3'.
(This is a temporary work-around as our VMs point to the Spark 2 Home by default).

NOTE:
     - To Run all tests in a folder
     - To Run a specific test file
     - To Run a specific test function in a file
     - To Run a test in debug mode.
Refer: tests/README.md

Script currently only supported to run on cloud DEV VMs as on-prem VMs are due to be decommissioned.
"""


def setup_environment():
    """
    Set SPARK_HOME to Spark 3 and update PYTHONPATH to use spark 3 configs
    """
    # Set Spark to use Version 3 by repointing to Spark 3 home path
    os.environ["SPARK_HOME"] = "/opt/cloudera/parcels/CDH/lib/spark3"
    cwd = os.getcwd()
    user_project_path = os.path.dirname(cwd)

    # Override Python Path using Spark 3 defined Python_Path
    updated_python_path = (
        f"/opt/cloudera/parcels/CDH/lib/spark3/python:"
        f"{user_project_path}:"
        f"/opt/cloudera/parcels/CDH/lib/spark3/python/lib/py4j-0.10.9.7-src.zip:"
        f"/opt/cloudera/parcels/CDH/lib/spark3/python/lib/pyspark.zip:"
        f"/opt/cloudera/parcels/CDH/lib/hwc_for_spark3/pyspark_hwc-spark3.zip:"
        f"/opt/cloudera/parcels/CDH/lib/spark3/python/lib/py4j-0.10.9.7-src.zip:"
        f"/opt/cloudera/parcels/CDH/lib/spark3/python/lib/pyspark.zip:"
        f"/opt/cloudera/parcels/CDH/lib/hwc_for_spark3/pyspark_hwc-spark3.zip"
    )

    os.environ['PYTHONPATH'] = updated_python_path

    # Print environment variables to confirm tests are running in the correct environment
    print(f"{cyan}SPARK_HOME set to: {os.environ['SPARK_HOME']}{reset}")
    print(f"{cyan}Prepended Spark 3 libs - Python Path:{reset}")
    for p in os.environ['PYTHONPATH'].split(":"):
        print(p)

    # Initialize log file
    if os.path.exists(OUTPUT_LOG):
        os.remove(OUTPUT_LOG)


def print_and_log_to_file(message):
    """
    Basic logger to print to stdout and also send same output to log file.
    """
    print(message)
    with open(OUTPUT_LOG, 'a') as file_log:
        file_log.write(f"{message}\n")


def generate_and_print_summary(result, test_total_count=None, progress_prefix=None):
    """
    Generate and print a summary of the test results.
    """
    passed_tests = []
    failed_tests = []
    error_tests = []

    for output in result:
        in_summary = False
        for line in output.splitlines():
            line = line.strip()
            # Look for summary block start
            if "short test summary info" in line:
                in_summary = True
                continue
            # End of summary block
            if in_summary and line.startswith("="):
                in_summary = False
                continue
            if in_summary:
                if line.startswith("PASSED"):
                    passed_tests.append(line.replace("PASSED", "").strip())
                elif line.startswith("FAILED"):
                    failed_tests.append(line.replace("FAILED", "").strip())
                elif line.startswith("ERROR"):
                    error_tests.append(line.replace("ERROR", "").strip())

    # Calculate counts
    passed_count = len(passed_tests)
    failed_count = len(failed_tests)
    error_count = len(error_tests)
    test_run_progress = passed_count + failed_count + error_count
    missing_count = (test_total_count or 0) - test_run_progress

    # Print summary
    if progress_prefix:
        print_and_log_to_file(f"\n{cyan}{progress_prefix}{reset}")
    print_and_log_to_file(f"{cyan}Tests run: {test_run_progress} out of {test_total_count or '?'}{reset}")
    if passed_count:
        print_and_log_to_file(f"{green}{passed_count} tests passed:{reset}")
        for p in passed_tests:
            print_and_log_to_file(f"{green}{p}{reset}")
    if failed_count:
        print_and_log_to_file(f"{red}{failed_count} tests failed:{reset}")
        for f in failed_tests:
            print_and_log_to_file(f"{red}{f}{reset}")
    if error_count:
        print_and_log_to_file(f"{red}{error_count} tests in error:{reset}")
        for e in error_tests:
            print_and_log_to_file(f"{red}{e}{reset}")

    print_and_log_to_file(f"{red if failed_count or error_count else green}"
          f"{passed_count} tests passed, {failed_count} tests failed. {error_count} tests in error."
          f"{reset}")
    print_and_log_to_file(f"{red if missing_count else green}{missing_count} not run tests{reset}")
    print_and_log_to_file("-" * 48)


def run_tests(test_folder=None, specific_test=None):
    setup_environment()

    test_total_count = 0
    # Initialize counts
    if test_folder:
        print(f"Folder to run tests on: {test_folder}")

        # Traverse the folder to find all test files
        for root, _, files in os.walk(test_folder):
            for file in files:
                if file.startswith("test_") and file.endswith(".py"):
                    file_path = os.path.join(root, file)
                    # Count occurrences of 'def test_' in the file
                    with open(file_path, 'r', encoding='utf-8') as f:
                        test_total_count += sum(1 for line in f if 'def test_' in line)

        print(f"{cyan}Total number of tests found in {test_folder} is {test_total_count}{reset}")

        # Get only actual test files to be run as a list
        test_files = [os.path.join(dp, f) for dp, dn, filenames in os.walk(test_folder) for f in filenames if
                      f.startswith("test_") and f.endswith(".py")]

        all_stdout = []
        for idx, test_file in enumerate(test_files, 1):
            print(f"{cyan}Running test file [{idx}/{len(test_files)}]: {test_file}{reset}")
            result = subprocess.run([sys.executable, "-m", "pytest", "-v", "-rA", test_file],
                                    stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE,
                                    text=True)
            print(result.stdout)
            print(result.stderr)
            all_stdout.append(result.stdout)

            end_time = datetime.datetime.now().strftime('%Y-%m-%d_%H:%M:%S')
            print(f"END TEST {end_time}: {test_file}\n")
            # Print progress summary so far
            generate_and_print_summary(result=all_stdout, test_total_count=test_total_count,
                                       progress_prefix=f"Progress after {idx}/{len(test_files)} test files:")

        # Print final summary of test results
        print(f"\n{cyan}***** FINAL TEST SUMMARY *****{reset}")
        generate_and_print_summary(result=all_stdout, test_total_count=test_total_count)

    elif specific_test:
        # Handle specific test file or test case
        if "::" in specific_test:
            # Specific test case or method
            test_target = specific_test
            test_total_count = 1
        else:
            # Specific test file
            test_target = os.path.abspath(specific_test)
            with open(specific_test, 'r', encoding='utf-8') as f:
                test_total_count += sum(1 for line in f if line.strip().startswith('def test_'))

        test_name = test_target.split("\\")[-1]
        print(f"Running specific test: {test_name}")
        if test_name.split("/")[-1] == "test_csv_validations.py":
            username = getpass.getuser()
            custom_staging_dir = f"hdfs:///user/{username}/spark3_test_staging"
            os.environ["PYSPARK_SUBMIT_ARGS"] = (
                f"--conf spark.yarn.stagingDir={custom_staging_dir} pyspark-shell"
            )
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-v", "-rA", test_target],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        print(result.stdout)
        print(result.stderr)

        # Print summary of test results
        generate_and_print_summary(result=[result.stdout], test_total_count=test_total_count)


if __name__ == "__main__":
    script_dir = os.path.dirname(os.path.abspath(__file__))
    default_test_folder = os.path.join(script_dir, "..", "tests")

    parser = argparse.ArgumentParser(description="Run unit tests on folder or specific test.")
    parser.add_argument("-f", "--folder", help="Test folder to run all test files in.")
    parser.add_argument("-t", "--test", help="Specific test file or test case.")

    args = parser.parse_args()

    # Determine test target based on input
    if args.test:

        if "::" in args.test:
            parts = args.test.split("::")
            test_file_path = os.path.abspath(parts[0]) + "::" + "::".join(parts[1:])
        else:
            test_file_path = os.path.abspath(args.test)

        run_tests(specific_test=test_file_path)

    elif args.folder:
        test_folder = os.path.abspath(args.folder)
        run_tests(test_folder=test_folder)

    else:
        # Optional: fallback to default if nothing passed
        run_tests(test_folder=default_test_folder)