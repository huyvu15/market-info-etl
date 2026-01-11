#!/bin/bash
# Script to deploy AWS Glue job
# Usage: ./deploy_glue_job.sh

set -e

# Configuration
JOB_NAME="market-info-bronze-to-silver-etl"
SCRIPT_S3_BUCKET="your-glue-scripts-bucket"
SCRIPT_S3_KEY="glue_etl_bronze_to_silver.py"
ROLE_ARN="arn:aws:iam::YOUR_ACCOUNT_ID:role/GlueServiceRole"
BRONZE_PATH="s3://market-info-datalake/bronze/"
SILVER_PATH="s3://market-info-datawarehouse/"

# Upload script to S3
echo "Uploading Glue script to S3..."
aws s3 cp glue_etl_bronze_to_silver.py s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY}

# Create or update Glue job
echo "Creating/updating Glue job..."
aws glue create-job \
  --name ${JOB_NAME} \
  --role ${ROLE_ARN} \
  --command Name=glueetl,ScriptLocation=s3://${SCRIPT_S3_BUCKET}/${SCRIPT_S3_KEY},PythonVersion=3 \
  --default-arguments '{
    "--job-language": "python",
    "--job-bookmark-option": "job-bookmark-enable",
    "--enable-metrics": "true",
    "--enable-spark-ui": "true",
    "--enable-continuous-cloudwatch-log": "true",
    "--S3_BRONZE_PATH": "'${BRONZE_PATH}'",
    "--S3_SILVER_PATH": "'${SILVER_PATH}'",
    "--TempDir": "s3://your-glue-temp-bucket/temp/",
    "--enable-glue-datacatalog": "true"
  }' \
  --glue-version 4.0 \
  --number-of-workers 10 \
  --worker-type G.1X \
  --max-retries 2 \
  --timeout 2880 \
  2>/dev/null || \
aws glue update-job \
  --job-name ${JOB_NAME} \
  --job-update '{
    "Role": "'${ROLE_ARN}'",
    "Command": {
      "Name": "glueetl",
      "ScriptLocation": "s3://'${SCRIPT_S3_BUCKET}'/'${SCRIPT_S3_KEY}'",
      "PythonVersion": "3"
    },
    "DefaultArguments": {
      "--job-language": "python",
      "--job-bookmark-option": "job-bookmark-enable",
      "--enable-metrics": "true",
      "--enable-spark-ui": "true",
      "--enable-continuous-cloudwatch-log": "true",
      "--S3_BRONZE_PATH": "'${BRONZE_PATH}'",
      "--S3_SILVER_PATH": "'${SILVER_PATH}'",
      "--TempDir": "s3://your-glue-temp-bucket/temp/",
      "--enable-glue-datacatalog": "true"
    },
    "GlueVersion": "4.0",
    "NumberOfWorkers": 10,
    "WorkerType": "G.1X",
    "MaxRetries": 2,
    "Timeout": 2880
  }'

echo "Glue job deployed successfully!"
echo "To run the job, use: aws glue start-job-run --job-name ${JOB_NAME}"

