"""
Example scripts to test Lambda function
"""

import boto3
import json
from lambda_function import lambda_handler

# Initialize Lambda client
lambda_client = boto3.client('lambda')

# Test queries for Gold Layer
TEST_QUERIES = {
    "dashboard_summary": {
        "query": """
            SELECT * FROM dashboard_summary 
            WHERE processing_date = (
                SELECT MAX(processing_date) FROM dashboard_summary
            )
        """,
        "description": "Get latest dashboard summary"
    },
    
    "platform_comparison": {
        "query": """
            SELECT 
                platform, 
                total_products, 
                avg_price, 
                avg_rating,
                total_reviews
            FROM platform_summary 
            WHERE processing_date = '2026-01-03'
            ORDER BY total_products DESC
        """,
        "description": "Compare platforms"
    },
    
    "top_products_by_rating": {
        "query": """
            SELECT 
                product_name,
                platform,
                price,
                rating,
                review_count,
                product_url
            FROM top_products 
            WHERE ranking_metric = 'rating' 
            AND processing_date = '2026-01-03'
            ORDER BY rating DESC, review_count DESC
            LIMIT 20
        """,
        "description": "Top products by rating"
    },
    
    "price_comparison": {
        "query": """
            SELECT 
                product_name,
                platform_count,
                min_price,
                max_price,
                price_difference,
                price_variance_percent
            FROM price_comparison 
            WHERE processing_date = '2026-01-03'
            AND price_difference > 50000
            ORDER BY price_difference DESC
            LIMIT 20
        """,
        "description": "Products with significant price differences"
    },
    
    "category_insights": {
        "query": """
            SELECT 
                platform,
                category_name,
                product_count,
                avg_price,
                avg_rating
            FROM category_insights 
            WHERE processing_date = '2026-01-03'
            ORDER BY product_count DESC
            LIMIT 20
        """,
        "description": "Top categories by product count"
    },
    
    "daily_trends": {
        "query": """
            SELECT 
                processing_date,
                platform,
                daily_product_count,
                daily_avg_price,
                daily_avg_rating
            FROM daily_trends 
            WHERE processing_date >= '2026-01-01'
            ORDER BY processing_date DESC, platform
        """,
        "description": "Daily trends over time"
    },
    
    "brand_analysis": {
        "query": """
            SELECT 
                platform,
                brand,
                product_count,
                avg_price,
                avg_rating
            FROM brand_analysis 
            WHERE processing_date = '2026-01-03'
            ORDER BY product_count DESC
            LIMIT 20
        """,
        "description": "Top brands by product count"
    },
    
    "unified_products_sample": {
        "query": """
            SELECT 
                product_name,
                platform,
                price,
                rating,
                review_count,
                category_name,
                brand
            FROM unified_products 
            WHERE processing_date = '2026-01-03'
            AND price BETWEEN 100000 AND 500000
            ORDER BY rating DESC
            LIMIT 50
        """,
        "description": "Sample products in price range"
    }
}


def invoke_lambda(query_name: str, custom_query: str = None):
    """
    Invoke Lambda function with a test query
    
    Args:
        query_name: Name of test query from TEST_QUERIES
        custom_query: Custom SQL query (optional)
    """
    if custom_query:
        event = {
            "query": custom_query,
            "database": "market_info_gold",
            "wait_for_completion": True,
            "max_results": 1000
        }
        description = "Custom query"
    else:
        if query_name not in TEST_QUERIES:
            print(f"Unknown query name: {query_name}")
            print(f"Available queries: {list(TEST_QUERIES.keys())}")
            return
        
        test_query = TEST_QUERIES[query_name]
        event = {
            "query": test_query["query"],
            "database": "market_info_gold",
            "wait_for_completion": True,
            "max_results": 1000
        }
        description = test_query["description"]
    
    print(f"\n{'='*60}")
    print(f"Testing: {description}")
    print(f"{'='*60}")
    print(f"Query: {event['query'][:100]}...")
    print(f"\nInvoking Lambda function...")
    
    try:
        # Invoke Lambda
        response = lambda_client.invoke(
            FunctionName='market-info-athena-query',
            Payload=json.dumps(event)
        )
        
        # Parse response
        result = json.loads(response['Payload'].read())
        
        if result['statusCode'] == 200:
            body = json.loads(result['body'])
            
            if body['Status'] == 'SUCCEEDED':
                print(f"\n✓ Query succeeded!")
                print(f"  Execution time: {body.get('ExecutionTimeInMillis', 0)} ms")
                print(f"  Data scanned: {body.get('DataScannedInBytes', 0) / 1024 / 1024:.2f} MB")
                
                if 'Results' in body:
                    results = body['Results']
                    print(f"\n  Columns: {', '.join(results['columns'])}")
                    print(f"  Rows returned: {results['row_count']}")
                    
                    # Print first few rows
                    if results['data']:
                        print(f"\n  First 3 rows:")
                        for i, row in enumerate(results['data'][:3], 1):
                            print(f"    Row {i}: {json.dumps(row, indent=6, default=str)}")
            else:
                print(f"\n✗ Query failed: {body.get('Error', 'Unknown error')}")
        else:
            print(f"\n✗ Lambda error: {result.get('body', 'Unknown error')}")
    
    except Exception as e:
        print(f"\n✗ Error: {str(e)}")


def test_all_queries():
    """Test all predefined queries"""
    print("Testing all queries...")
    for query_name in TEST_QUERIES.keys():
        invoke_lambda(query_name)
        print("\n")


if __name__ == '__main__':
    import sys
    
    if len(sys.argv) > 1:
        query_name = sys.argv[1]
        invoke_lambda(query_name)
    else:
        print("Usage: python test_examples.py <query_name>")
        print("\nAvailable queries:")
        for name, test_query in TEST_QUERIES.items():
            print(f"  - {name}: {test_query['description']}")
        print("\nOr test all:")
        print("  python test_examples.py all")

