#!/bin/bash
ccpst_db=$1
echo "This is the script for steps to change CCPSST $ccpst_db tables to non transactional tables.
      Below the steps :
       1. Creating temporary tables
       2. Insert into temporary tables from base tables
       3. Drop and Create base table with non transactional
       4. Insert into base tables from temp tables
       5. Compare all rows are same and sum of numeric values if same
       6. Drop the temp tables" > check_out.txt
echo "***CCPSST Databaase=$ccpst_db ***" >> check_out.txt
echo "Starting Step1: Creating temp tables in $ccpst_db">> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step1.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step1 -> SUCCESS" >> check_out.txt
        echo "*** List all tables in $ccpst_db: ***"
        beeline  --hivevar consume_db_anl=$ccpst_db -e "use ${hivevar:consume_db_anl};show tables"
else
        echo "Step1 -> failed" >> check_out.txt
fi
echo "*** Starting Step2: Inserting data into Temp tables ***" >> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step2.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step2 -> SUCCESS" >> check_out.txt
        echo "*** Compare counts between base and temp tables in $ccpst_db: ***"
        beeline  --hivevar consume_db_anl=$ccpst_db -f count_compare.hql >>check_out.txt
else
        echo "Step2 -> failed" >> check_out.txt
fi
echo "*** Starting Step3: Drop base table and create with non transactional ***" >> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step3.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step3 -> SUCCESS" >> check_out.txt
else
        echo "Step3 -> failed" >> check_out.txt
fi
echo "*** Starting Step4: Insert into base table from temp table ***" >> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step4.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step4 -> SUCCESS" >> check_out.txt
else
        echo "Step3 -> failed" >> check_out.txt
fi
echo "*** Starting Step5: Check data comparison ***" >> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f count_compare.hql >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f row_compare.hql >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f nsum_integer_columns_compare.hql >>check_out.txt

echo "*** Please check the comparision and if ok run non_trans_tables_step5 manually ***" >> check_out.txt



