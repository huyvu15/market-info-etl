#!/bin/bash
# Script to deploy Lambda function for Athena queries
# Usage: ./deploy.sh

set -e

# Configuration
FUNCTION_NAME="market-info-athena-query"
ROLE_NAME="lambda-athena-query-role"
REGION="ap-southeast-1"  # Change to your region
RUNTIME="python3.11"
TIMEOUT=300
MEMORY_SIZE=512
HANDLER="lambda_function.lambda_handler"

# Create deployment package
echo "Creating deployment package..."
zip -r lambda_function.zip lambda_function.py

# Create IAM role (if not exists)
echo "Creating IAM role..."
aws iam create-role \
  --role-name ${ROLE_NAME} \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }' 2>/dev/null || echo "Role already exists"

# Attach policies
echo "Attaching policies..."
aws iam put-role-policy \
  --role-name ${ROLE_NAME} \
  --policy-name AthenaQueryPolicy \
  --policy-document file://iam_policy.json

# Wait for role to be ready
echo "Waiting for role to be ready..."
sleep 5

# Get role ARN
ROLE_ARN=$(aws iam get-role --role-name ${ROLE_NAME} --query 'Role.Arn' --output text)

# Create or update Lambda function
echo "Creating/updating Lambda function..."
aws lambda create-function \
  --function-name ${FUNCTION_NAME} \
  --runtime ${RUNTIME} \
  --role ${ROLE_ARN} \
  --handler ${HANDLER} \
  --zip-file fileb://lambda_function.zip \
  --timeout ${TIMEOUT} \
  --memory-size ${MEMORY_SIZE} \
  --environment Variables="{
    ATHENA_DATABASE=market_info_gold,
    ATHENA_WORKGROUP=primary,
    S3_QUERY_RESULTS_BUCKET=your-athena-results-bucket
  }" \
  2>/dev/null || \
aws lambda update-function-code \
  --function-name ${FUNCTION_NAME} \
  --zip-file fileb://lambda_function.zip

# Update function configuration
aws lambda update-function-configuration \
  --function-name ${FUNCTION_NAME} \
  --timeout ${TIMEOUT} \
  --memory-size ${MEMORY_SIZE} \
  --environment Variables="{
    ATHENA_DATABASE=market_info_gold,
    ATHENA_WORKGROUP=primary,
    S3_QUERY_RESULTS_BUCKET=your-athena-results-bucket
  }" 2>/dev/null || true

# Clean up
rm lambda_function.zip

echo "Lambda function deployed successfully!"
echo "Function name: ${FUNCTION_NAME}"
echo "Role ARN: ${ROLE_ARN}"

