#!/bin/bash
ccpst_db=$1
echo "This is the script for steps to change CCPSST $ccpst_db tables to non transactional tables.
      Below the steps :
       1. Creating temporary tables
       2. Insert into temporary tables from base tables
	      If step 2 is successful run below checks
		    2.a compare the row counts 
		    2.b compare entire rows
		    2.c compare the sum of decimal columns 
       ! Script will wait for a response from user to proceed to next steps			
       3. Drop and Create base table with non transactional
       4. Insert into base tables from temp tables
	      If step 2 is successful run below checks
		    4.a compare the row counts 
		    4.b compare entire rows
                    4.c compare the sum of decimal columns
	   ! Script will wait for a response from user to proceed to next steps
       5. Drop the temp tables" > check_out.txt
echo "***CCPSST Databaase=$ccpst_db ***" >> check_out.txt
echo "Starting Step1: Creating temp tables in $ccpst_db">> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step1.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step1 -> SUCCESS" >>check_out.txt
        echo "*** List all tables in $ccpst_db: ***" >>check_out.txt
        beeline -e "use $ccpst_db;show tables" >>check_out.txt
else
        echo "Step1 -> failed" >>check_out.txt
fi
echo "*** Starting Step2: Inserting data into Temp tables and compare ***" >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step2.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step2 -> SUCCESS" >>check_out.txt
        echo "*** Check count comparison - base and temp tabls in $ccpst_db: ***" >>check_out.txt
        beeline  --hivevar consume_db_anl=$ccpst_db -f count_compare.hql >>check_out.txt
		echo "*** Check count comparison completed" >>check_out.txt
		echo "*** Check row comparison - base and temp tabls in $ccpst_db: ***" >>check_out.txt
        beeline  --hivevar consume_db_anl=$ccpst_db -f row_compare.hql >>check_out.txt
		echo "*** Check row comparison completed" >>check_out.txt
		echo "*** Check sum of interger columns comparison -  base and temp tabls in $ccpst_db: ***" >>check_out.txt
		beeline  --hivevar consume_db_anl=$ccpst_db -f sum_integer_columns_compare.hql >>check_out.txt
		echo "*** Check sum of interger columns comparison" >> 
else
        echo "Step2 -> failed" >>check_out.txt
fi
echo "*** Confirmation to process Next steps : please respond ***" >>check_out.txt
read -p "Please check the out put and confirm y/n). if output is ok press 'y' to next steps else n to exit: " response 
if [[ "$response" =~ ^[Nn]$ ]]; then
     echo "Response = No! Exiting" >>check_out.txt
    exit 0
elif [[ "$response" =~ ^[Yy]$ ]]; then
		echo "Yes, Proceeding to Next steps!" >>check_out.txt
fi
echo "*** Starting Step3: Drop base table and create with non transactional ***" >>check_out.txt
echo "*** Drop base tables ***"  >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step3.hql >>check_out.txt
echo "*** Drop base tables completed ***" >>check_out.txt
echo "*** Create base tables ***" >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step3b.hql
echo "*** Create base tables completed ***" >>check_out.txt
echo "*** List tables ***" >>check_out.txt
beeline -e "use $ccpst_db;show tables" >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step3 -> SUCCESS" >>check_out.txt
else
        echo "Step3 -> failed" >>check_out.txt
fi
echo "*** Starting Step4: Insert into base table from temp table ***" >>check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step4.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step2 -> SUCCESS" >>check_out.txt
        echo "*** Check count comparison - base and temp tabls in $ccpst_db: ***" >>check_out.txt
        beeline  --hivevar consume_db_anl=$ccpst_db -f count_compare.hql >>check_out.txt
		echo "*** Check count comparison completed" >>check_out.txt
		echo "*** Check row comparison - base and temp tabls in $ccpst_db: ***" >>check_out.txt
        beeline  --hivevar consume_db_anl=$ccpst_db -f row_compare.hql >>check_out.txt
		echo "*** Check row comparison completed" >>check_out.txt
		echo "*** Check sum of interger columns comparison -  base and temp tabls in $ccpst_db: ***" >>check_out.txt
		beeline  --hivevar consume_db_anl=$ccpst_db -f sum_integer_columns_compare.hql >>check_out.txt
		echo "*** Check sum of interger columns comparison" >> 
else
        echo "Step4 -> failed" >>check_out.txt
fi
echo "*** Confirmation to process Next steps : please respond ***" >>check_out.txt
read -p "Please check the out put and confirm y/n). if output is ok press 'y' to next steps else n to exit: " response 
if [[ "$response" =~ ^[Nn]$ ]]; then
     echo "Response = No! Exiting" >>check_out.txt
    exit 0
elif [[ "$response" =~ ^[Yy]$ ]]; then
		echo "Yes, Proceeding to Next steps!" >>check_out.txt
fi
echo "*** Starting Step5: Drop temp table ***" >> check_out.txt
beeline  --hivevar consume_db_anl=$ccpst_db -f non_trans_tables_step5.hql >>check_out.txt
if [ $? -eq 0 ]
then
        echo "Step 5 -> SUCCESS" >>check_out.txt
		echo "Completed the process!!!"
else
        echo "Step5 -> failed" >>check_out.txt
fi