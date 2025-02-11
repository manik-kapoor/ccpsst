"""
This is a script that can be run to combine multiple HQL files into one, which allows for easy creation of new tables.
The output file contains the joined CREATE TABLE statements
To execute, navigate to terminal and run `python join_hive_scripts.py`
"""

import os

# List of zones and types of tables to be created
dirs = ['consume_zone', 'refined_zone', 'structured_zone']
types = ['Credit', 'Liquidity']

# NOTE - Change this based on your username
user = "john.doe"

# Output file
output_file = 'combined_hive_scripts.txt'
# Open the output file in write mode
with open(output_file, 'w') as outfile:
    for d in dirs:
        for t in types:
            # User needs to be your username e.g. justin.myerson
            input_directory = f'/home/{user}/data_engineering_ccp_stresstesting/hive/{d}/{t}/'
            # Iterate through all files in the directory
            for filename in os.listdir(input_directory):
                # Construct the full file path
                file_path = os.path.join(input_directory, filename)
                # Check if it's a file (not a directory)
                if os.path.isfile(file_path):
                    # Open each input file in read mode
                    with open(file_path, 'r') as infile:
                        # Read the contents of the input file and write to the output file
                        outfile.write(infile.read())
                        # Optionally, add a newline to separate contents of different files
                        outfile.write('\n')

            print(f"All files in {input_directory} have been concatenated into {output_file}")
