#!/bin/bash

echo "run beeline"

# amend below to appropriate files and paths you want to run and file to output
beeline --silent=true -f ./non_trans_tables_2b_4b_checks.hql > ./checks_output.txt
