#!/bin/bash
# Script to deploy AWS Glue Gold ETL job
# Usage: ./deploy_gold_etl_job.sh

set -e

# Configuration - Update these values
JOB_NAME="market-info-silver-to-gold-etl"
SCRIPT_S3_BUCKET="your-glue-scripts-bucket"
SCRIPT_S3_KEY="glue_etl_silver_to_gold.py"
ROLE_ARN="arn:aws:iam::YOUR_ACCOUNT_ID:role/GlueServiceRole"
SILVER_PATH="s3://market-info-datawarehouse/"
GOLD_PATH="s3://market-info-datawarehouse/gold/"
GLUE_DATABASE="market_info_silver"
TEMP_DIR="s3://your-glue-temp-bucket/temp/"
SPARK_LOGS_PATH="s3://your-glue-logs-bucket/spark-logs/"

echo "=========================================="
echo "Deploying AWS Glue Gold ETL Job"
echo "=========================================="

# Step 1: Upload script to S3
echo ""
echo "Step 1: Uploading Glue script to S3..."
aws s3 cp glue_etl_silver_to_gold.py s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY}

if [ $? -eq 0 ]; then
    echo "✓ Script uploaded successfully"
else
    echo "✗ Failed to upload script"
    exit 1
fi

# Step 2: Create or update Glue job
echo ""
echo "Step 2: Creating/updating Glue job..."

# Check if job exists
JOB_EXISTS=$(aws glue get-job --job-name ${JOB_NAME} 2>/dev/null || echo "NOT_FOUND")

if [ "$JOB_EXISTS" == "NOT_FOUND" ]; then
    echo "  Creating new job..."
    aws glue create-job \
      --name ${JOB_NAME} \
      --role ${ROLE_ARN} \
      --command Name=glueetl,ScriptLocation=s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY},PythonVersion=3 \
      --default-arguments "{
        \"--job-language\": \"python\",
        \"--job-bookmark-option\": \"job-bookmark-disable\",
        \"--enable-metrics\": \"true\",
        \"--enable-spark-ui\": \"true\",
        \"--spark-event-logs-path\": \"${SPARK_LOGS_PATH}\",
        \"--enable-continuous-cloudwatch-log\": \"true\",
        \"--S3_SILVER_PATH\": \"${SILVER_PATH}\",
        \"--S3_GOLD_PATH\": \"${GOLD_PATH}\",
        \"--GLUE_DATABASE\": \"${GLUE_DATABASE}\",
        \"--TempDir\": \"${TEMP_DIR}\",
        \"--enable-glue-datacatalog\": \"true\"
      }" \
      --glue-version 4.0 \
      --number-of-workers 10 \
      --worker-type G.1X \
      --max-retries 2 \
      --timeout 2880
    
    if [ $? -eq 0 ]; then
        echo "✓ Job created successfully"
    else
        echo "✗ Failed to create job"
        exit 1
    fi
else
    echo "  Updating existing job..."
    aws glue update-job \
      --job-name ${JOB_NAME} \
      --job-update "{
        \"Role\": \"${ROLE_ARN}\",
        \"Command\": {
          \"Name\": \"glueetl\",
          \"ScriptLocation\": \"s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY}\",
          \"PythonVersion\": \"3\"
        },
        \"DefaultArguments\": {
          \"--job-language\": \"python\",
          \"--job-bookmark-option\": \"job-bookmark-disable\",
          \"--enable-metrics\": \"true\",
          \"--enable-spark-ui\": \"true\",
          \"--spark-event-logs-path\": \"${SPARK_LOGS_PATH}\",
          \"--enable-continuous-cloudwatch-log\": \"true\",
          \"--S3_SILVER_PATH\": \"${SILVER_PATH}\",
          \"--S3_GOLD_PATH\": \"${GOLD_PATH}\",
          \"--GLUE_DATABASE\": \"${GLUE_DATABASE}\",
          \"--TempDir\": \"${TEMP_DIR}\",
          \"--enable-glue-datacatalog\": \"true\"
        },
        \"GlueVersion\": \"4.0\",
        \"NumberOfWorkers\": 10,
        \"WorkerType\": \"G.1X\",
        \"MaxRetries\": 2,
        \"Timeout\": 2880
      }"
    
    if [ $? -eq 0 ]; then
        echo "✓ Job updated successfully"
    else
        echo "✗ Failed to update job"
        exit 1
    fi
fi

echo ""
echo "=========================================="
echo "Deployment completed successfully!"
echo "=========================================="
echo ""
echo "Job Name: ${JOB_NAME}"
echo "Script Location: s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY}"
echo ""
echo "To run the job:"
echo "  aws glue start-job-run --job-name ${JOB_NAME}"
echo ""
echo "To view job details:"
echo "  aws glue get-job --job-name ${JOB_NAME}"
echo ""

