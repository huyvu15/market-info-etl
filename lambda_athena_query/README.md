# Lambda Function: Athena Query for Gold Layer

Lambda function để truy vấn dữ liệu từ Gold Layer thông qua Athena.

## Cấu trúc

```
lambda_athena_query/
├── lambda_function.py    # Main Lambda function code
├── requirements.txt       # Python dependencies
├── iam_policy.json       # IAM policy cho Lambda role
├── deploy.sh             # Script deploy Lambda
└── README.md             # Hướng dẫn sử dụng
```

## Cài đặt

### 1. Cấu hình

Sửa các biến trong `lambda_function.py`:
- `ATHENA_DATABASE`: Tên database (mặc định: `market_info_gold`)
- `ATHENA_WORKGROUP`: Athena workgroup (mặc định: `primary`)
- `S3_QUERY_RESULTS_BUCKET`: Bucket lưu kết quả query Athena

### 2. Deploy

```bash
cd lambda_athena_query
chmod +x deploy.sh
./deploy.sh
```

Hoặc deploy thủ công:
```bash
# Tạo deployment package
zip -r lambda_function.zip lambda_function.py

# Tạo Lambda function qua AWS CLI
aws lambda create-function \
  --function-name market-info-athena-query \
  --runtime python3.11 \
  --role arn:aws:iam::YOUR_ACCOUNT:role/lambda-athena-query-role \
  --handler lambda_function.lambda_handler \
  --zip-file fileb://lambda_function.zip \
  --timeout 300 \
  --memory-size 512
```

## Sử dụng

### Invoke Lambda qua AWS CLI

```bash
aws lambda invoke \
  --function-name market-info-athena-query \
  --payload '{
    "query": "SELECT * FROM dashboard_summary LIMIT 10",
    "database": "market_info_gold"
  }' \
  response.json

cat response.json
```

### Invoke qua API Gateway (nếu có)

```bash
curl -X POST https://your-api-gateway-url/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "SELECT platform, total_products, avg_price FROM platform_summary WHERE processing_date = '\''2026-01-03'\''"
  }'
```

### Invoke từ Python

```python
import boto3
import json

lambda_client = boto3.client('lambda')

response = lambda_client.invoke(
    FunctionName='market-info-athena-query',
    Payload=json.dumps({
        'query': 'SELECT * FROM dashboard_summary LIMIT 10',
        'database': 'market_info_gold',
        'wait_for_completion': True,
        'max_results': 100
    })
)

result = json.loads(response['Payload'].read())
print(json.dumps(result, indent=2))
```

## Event Format

### Input Event

```json
{
  "query": "SELECT * FROM dashboard_summary LIMIT 10",
  "database": "market_info_gold",  // Optional, default: market_info_gold
  "workgroup": "primary",           // Optional, default: primary
  "wait_for_completion": true,      // Optional, default: true
  "max_wait_time": 300,             // Optional, default: 300 seconds
  "max_results": 1000               // Optional, default: 1000 rows
}
```

### Output Response

```json
{
  "statusCode": 200,
  "body": {
    "QueryExecutionId": "abc-123-def",
    "Status": "SUCCEEDED",
    "DataScannedInBytes": 1024000,
    "ExecutionTimeInMillis": 1500,
    "Results": {
      "columns": ["total_products", "avg_price", "avg_rating"],
      "data": [
        {
          "total_products": 1000,
          "avg_price": 150000,
          "avg_rating": 4.5
        }
      ],
      "row_count": 1
    }
  }
}
```

## Ví dụ Queries

### 1. Dashboard Summary

```json
{
  "query": "SELECT * FROM dashboard_summary WHERE processing_date = (SELECT MAX(processing_date) FROM dashboard_summary)"
}
```

### 2. Platform Comparison

```json
{
  "query": "SELECT platform, total_products, avg_price, avg_rating FROM platform_summary WHERE processing_date = '2026-01-03' ORDER BY total_products DESC"
}
```

### 3. Top Products

```json
{
  "query": "SELECT product_name, platform, price, rating, review_count FROM top_products WHERE ranking_metric = 'rating' AND processing_date = '2026-01-03' ORDER BY rating DESC LIMIT 20"
}
```

### 4. Price Comparison

```json
{
  "query": "SELECT product_name, platform_count, min_price, max_price, price_difference FROM price_comparison WHERE processing_date = '2026-01-03' ORDER BY price_difference DESC LIMIT 20"
}
```

### 5. Category Insights

```json
{
  "query": "SELECT platform, category_name, product_count, avg_price FROM category_insights WHERE processing_date = '2026-01-03' ORDER BY product_count DESC LIMIT 20"
}
```

### 6. Daily Trends

```json
{
  "query": "SELECT processing_date, platform, daily_product_count, daily_avg_price FROM daily_trends WHERE processing_date >= '2026-01-01' ORDER BY processing_date, platform"
}
```

## Lưu ý

1. **Timeout**: Lambda timeout mặc định là 300 giây (5 phút). Nếu query lâu hơn, set `wait_for_completion: false` và check status sau.

2. **Memory**: Tăng memory nếu query lớn (512MB - 3008MB).

3. **Cost**: Athena tính phí theo data scanned. Sử dụng partition và LIMIT để giảm cost.

4. **Security**: 
   - Sử dụng IAM role với least privilege
   - Enable VPC nếu cần
   - Encrypt query results

5. **Error Handling**: Function sẽ trả về error message nếu query fail.

## Troubleshooting

### Query timeout
- Tăng `max_wait_time` trong event
- Hoặc set `wait_for_completion: false` và check status sau

### Permission denied
- Kiểm tra IAM role có đủ quyền
- Kiểm tra Athena workgroup permissions

### No results
- Kiểm tra database và table name đúng
- Kiểm tra partition columns trong WHERE clause

