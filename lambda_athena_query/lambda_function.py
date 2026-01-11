"""
AWS Lambda Function: Query Athena Gold Layer
Executes SQL queries on Athena and returns results from gold layer
"""

import json
import boto3
import time
from typing import Dict, List, Any, Optional
from botocore.exceptions import ClientError

# Initialize AWS clients
athena_client = boto3.client('athena')
s3_client = boto3.client('s3')

# Configuration
ATHENA_DATABASE = 'market_info_gold'  # Gold layer database
ATHENA_WORKGROUP = 'primary'  # Default workgroup
S3_QUERY_RESULTS_BUCKET = 'your-athena-results-bucket'  # Bucket for Athena query results
S3_QUERY_RESULTS_PREFIX = 'athena-results/'  # Prefix for results


def execute_athena_query(
    query: str,
    database: str = ATHENA_DATABASE,
    workgroup: str = ATHENA_WORKGROUP,
    output_location: Optional[str] = None
) -> Dict[str, Any]:
    """
    Execute SQL query on Athena
    
    Args:
        query: SQL query string
        database: Athena database name
        workgroup: Athena workgroup name
        output_location: S3 location for query results (optional)
    
    Returns:
        Dictionary with query execution details
    """
    if not output_location:
        output_location = f's3://{S3_QUERY_RESULTS_BUCKET}/{S3_QUERY_RESULTS_PREFIX}'
    
    try:
        response = athena_client.start_query_execution(
            QueryString=query,
            QueryExecutionContext={
                'Database': database
            },
            ResultConfiguration={
                'OutputLocation': output_location,
                'EncryptionConfiguration': {
                    'EncryptionOption': 'SSE_S3'
                }
            },
            WorkGroup=workgroup
        )
        
        return {
            'QueryExecutionId': response['QueryExecutionId'],
            'status': 'RUNNING'
        }
    except ClientError as e:
        raise Exception(f"Error starting Athena query: {str(e)}")


def get_query_status(query_execution_id: str) -> Dict[str, Any]:
    """
    Get status of Athena query execution
    
    Args:
        query_execution_id: Query execution ID
    
    Returns:
        Dictionary with query status and results if completed
    """
    try:
        response = athena_client.get_query_execution(
            QueryExecutionId=query_execution_id
        )
        
        status = response['QueryExecution']['Status']['State']
        status_change_reason = response['QueryExecution']['Status'].get('StateChangeReason', '')
        
        result = {
            'QueryExecutionId': query_execution_id,
            'Status': status,
            'StatusChangeReason': status_change_reason
        }
        
        if status == 'SUCCEEDED':
            result['DataScannedInBytes'] = response['QueryExecution']['Statistics'].get('DataScannedInBytes', 0)
            result['ExecutionTimeInMillis'] = response['QueryExecution']['Statistics'].get('TotalExecutionTimeInMillis', 0)
        elif status == 'FAILED':
            result['Error'] = status_change_reason
        
        return result
    except ClientError as e:
        raise Exception(f"Error getting query status: {str(e)}")


def wait_for_query_completion(query_execution_id: str, max_wait_time: int = 300) -> Dict[str, Any]:
    """
    Wait for Athena query to complete
    
    Args:
        query_execution_id: Query execution ID
        max_wait_time: Maximum wait time in seconds
    
    Returns:
        Query status dictionary
    """
    start_time = time.time()
    
    while True:
        status = get_query_status(query_execution_id)
        
        if status['Status'] in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            return status
        
        if time.time() - start_time > max_wait_time:
            raise Exception(f"Query timeout after {max_wait_time} seconds")
        
        time.sleep(2)  # Wait 2 seconds before checking again


def get_query_results(query_execution_id: str, max_results: int = 1000) -> Dict[str, Any]:
    """
    Get results from completed Athena query
    
    Args:
        query_execution_id: Query execution ID
        max_results: Maximum number of rows to return
    
    Returns:
        Dictionary with query results
    """
    try:
        # Get query results
        response = athena_client.get_query_results(
            QueryExecutionId=query_execution_id,
            MaxResults=max_results
        )
        
        # Parse results
        result_set = response['ResultSet']
        column_info = result_set['ResultSetMetadata']['ColumnInfo']
        rows = result_set['Rows']
        
        # Extract column names
        columns = [col['Name'] for col in column_info]
        
        # Extract data rows (skip header row)
        data = []
        for row in rows[1:]:  # Skip first row (header)
            row_data = {}
            for i, col in enumerate(columns):
                value = row['Data'][i].get('VarCharValue', None)
                # Try to convert to appropriate type
                if value is not None:
                    # Try to convert to number if possible
                    try:
                        if '.' in value:
                            row_data[col] = float(value)
                        else:
                            row_data[col] = int(value)
                    except (ValueError, TypeError):
                        row_data[col] = value
                else:
                    row_data[col] = None
            data.append(row_data)
        
        return {
            'columns': columns,
            'data': data,
            'row_count': len(data)
        }
    except ClientError as e:
        raise Exception(f"Error getting query results: {str(e)}")


def execute_and_get_results(
    query: str,
    database: str = ATHENA_DATABASE,
    workgroup: str = ATHENA_WORKGROUP,
    wait_for_completion: bool = True,
    max_wait_time: int = 300,
    max_results: int = 1000
) -> Dict[str, Any]:
    """
    Execute Athena query and get results
    
    Args:
        query: SQL query string
        database: Athena database name
        workgroup: Athena workgroup name
        wait_for_completion: Whether to wait for query completion
        max_wait_time: Maximum wait time in seconds
        max_results: Maximum number of rows to return
    
    Returns:
        Dictionary with query results
    """
    # Start query execution
    execution = execute_athena_query(query, database, workgroup)
    query_execution_id = execution['QueryExecutionId']
    
    if not wait_for_completion:
        return {
            'QueryExecutionId': query_execution_id,
            'Status': 'RUNNING',
            'Message': 'Query is running. Use QueryExecutionId to check status later.'
        }
    
    # Wait for completion
    status = wait_for_query_completion(query_execution_id, max_wait_time)
    
    if status['Status'] != 'SUCCEEDED':
        return {
            'QueryExecutionId': query_execution_id,
            'Status': status['Status'],
            'Error': status.get('Error', status.get('StatusChangeReason', 'Unknown error'))
        }
    
    # Get results
    results = get_query_results(query_execution_id, max_results)
    
    return {
        'QueryExecutionId': query_execution_id,
        'Status': 'SUCCEEDED',
        'DataScannedInBytes': status.get('DataScannedInBytes', 0),
        'ExecutionTimeInMillis': status.get('ExecutionTimeInMillis', 0),
        'Results': results
    }


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Lambda handler function
    
    Expected event format:
    {
        "query": "SELECT * FROM dashboard_summary LIMIT 10",
        "database": "market_info_gold",  # Optional
        "workgroup": "primary",  # Optional
        "wait_for_completion": true,  # Optional, default true
        "max_wait_time": 300,  # Optional, default 300 seconds
        "max_results": 1000  # Optional, default 1000 rows
    }
    
    Returns:
    {
        "statusCode": 200,
        "body": {
            "QueryExecutionId": "...",
            "Status": "SUCCEEDED",
            "Results": {
                "columns": [...],
                "data": [...],
                "row_count": 10
            }
        }
    }
    """
    try:
        # Parse event
        query = event.get('query')
        if not query:
            return {
                'statusCode': 400,
                'body': json.dumps({
                    'error': 'Missing required parameter: query'
                })
            }
        
        database = event.get('database', ATHENA_DATABASE)
        workgroup = event.get('workgroup', ATHENA_WORKGROUP)
        wait_for_completion = event.get('wait_for_completion', True)
        max_wait_time = event.get('max_wait_time', 300)
        max_results = event.get('max_results', 1000)
        
        # Execute query
        result = execute_and_get_results(
            query=query,
            database=database,
            workgroup=workgroup,
            wait_for_completion=wait_for_completion,
            max_wait_time=max_wait_time,
            max_results=max_results
        )
        
        return {
            'statusCode': 200,
            'body': json.dumps(result, default=str)
        }
    
    except Exception as e:
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e),
                'type': type(e).__name__
            })
        }


# Example usage for testing
if __name__ == '__main__':
    # Test event
    test_event = {
        'query': 'SELECT * FROM dashboard_summary LIMIT 5',
        'database': 'market_info_gold',
        'wait_for_completion': True,
        'max_results': 100
    }
    
    result = lambda_handler(test_event, None)
    print(json.dumps(result, indent=2, default=str))

