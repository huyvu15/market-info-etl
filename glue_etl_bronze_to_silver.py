import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.functions import (
    col, when, regexp_replace, trim, lower, upper, lit, 
    current_timestamp, to_date, to_timestamp, explode,
    split, regexp_extract
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
import json
import re
from datetime import datetime

# Initialize Glue context
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BRONZE_PATH', 'S3_SILVER_PATH'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configuration
S3_BRONZE_PATH = args['S3_BRONZE_PATH']
S3_SILVER_PATH = args['S3_SILVER_PATH']
PLATFORMS = ['amazon', 'shopee', 'tiki', 'tiktok']


def clean_text_field(df, column_name):
    """Clean text fields: remove extra whitespace, HTML tags, normalize"""
    if column_name in df.columns:
        df = df.withColumn(
            column_name,
            when(col(column_name).isNotNull(),
                 trim(regexp_replace(
                     regexp_replace(col(column_name), '<[^>]+>', ''),
                     '\\s+', ' '
                 )))
            .otherwise(None)
        )
    return df


def normalize_price(price):
    """Normalize price to integer (VND)"""
    if price is None:
        return None
    if isinstance(price, (int, float)):
        return int(price)
    if isinstance(price, str):
        price = price.replace(',', '').replace('.', '').strip()
        try:
            return int(float(price))
        except:
            return None
    return None


def normalize_price_string(price_str):
    """Normalize price string like '$20.99' to float"""
    if price_str is None or price_str == "None":
        return None
    try:
        # Remove $ and commas, convert to float
        cleaned = str(price_str).replace("$", "").replace(",", "").strip()
        return float(cleaned)
    except:
        return None

def process_amazon_data(df):
    """Process and clean Amazon data from new structure"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Map from new Amazon structure to standard schema
    # New structure has: asin, product_name, price_x, price_y, sub_department, etc.
    cleaned_df = df.select(
        col("asin").alias("product_id"),
        col("asin").alias("sku"),  # Use ASIN as SKU
        col("product_name").alias("product_name"),
        # Use price_y (P2 price) if available, otherwise price_x (P1 price)
        when(col("price_y").isNotNull() & (col("price_y") != "None"), col("price_y"))
        .otherwise(col("price_x")).alias("price_raw"),
        col("price_x").alias("price_p1"),
        col("price_y").alias("price_p2"),
        col("coupon_discount").alias("coupon_discount"),
        col("rating").alias("rating"),
        col("review").alias("review_count"),
        col("image_url").alias("image_url"),
        col("link").alias("product_url"),
        col("description").alias("description"),
        col("sub_department").alias("keyword"),
        col("department").alias("category_name"),
        col("day_delivered").alias("delivery_info"),
        col("date_added").alias("crawl_date"),
        col("manufacturer").alias("manufacturer"),
        col("store").alias("seller_name"),
        col("country_of_origin").alias("country_of_origin"),
        col("best_sellers_rank").alias("best_sellers_rank"),
        col("color").alias("color"),
        col("item_model_number").alias("item_model_number"),
        col("item_weight").alias("item_weight"),
        col("dimension").alias("dimension"),
        col("date_first_available").alias("date_first_available"),
        col("amazon_global_shipping").alias("shipping_cost"),
        col("estimated_import_charges").alias("import_charges"),
        col("rating_5_star").alias("rating_5_star"),
        col("rating_4_star").alias("rating_4_star"),
        col("rating_3_star").alias("rating_3_star"),
        col("rating_2_star").alias("rating_2_star"),
        col("rating_1_star").alias("rating_1_star"),
        lit("amazon").alias("platform"),
        current_timestamp().alias("processed_at")
    )
    
    # Clean text fields
    cleaned_df = clean_text_field(cleaned_df, "product_name")
    cleaned_df = clean_text_field(cleaned_df, "description")
    cleaned_df = clean_text_field(cleaned_df, "seller_name")
    cleaned_df = clean_text_field(cleaned_df, "category_name")
    cleaned_df = clean_text_field(cleaned_df, "keyword")
    cleaned_df = clean_text_field(cleaned_df, "manufacturer")
    
    # Normalize prices - convert price strings to numeric values
    # Extract numeric value from price strings like "$20.99"
    cleaned_df = cleaned_df.withColumn(
        "price",
        when(col("price_raw").isNotNull() & (col("price_raw") != "None"),
             regexp_replace(regexp_replace(col("price_raw"), "\\$", ""), ",", "").cast("double"))
        .otherwise(None)
    )
    
    # Parse rating to float
    cleaned_df = cleaned_df.withColumn(
        "rating",
        when(col("rating").isNotNull() & (col("rating") != "None"),
             col("rating").cast("double")).otherwise(None)
    )
    
    # Parse review_count to int (remove commas if present)
    cleaned_df = cleaned_df.withColumn(
        "review_count",
        when(col("review_count").isNotNull() & (col("review_count") != "None"),
             regexp_replace(col("review_count"), ",", "").cast("int")).otherwise(None)
    )
    
    # Parse coupon_discount to double (remove % if present)
    cleaned_df = cleaned_df.withColumn(
        "coupon_discount_value",
        when(col("coupon_discount").isNotNull() & (col("coupon_discount") != "0") & (col("coupon_discount") != "None"),
             regexp_replace(regexp_replace(col("coupon_discount"), "%", ""), "\\$", "").cast("double"))
        .otherwise(None)
    )
    
    # Parse date_first_available
    cleaned_df = cleaned_df.withColumn(
        "date_first_available_parsed",
        when(col("date_first_available").isNotNull() & (col("date_first_available") != "None"),
             to_date(col("date_first_available"), "MMMM d, yyyy")).otherwise(None)
    )
    
    # Parse crawl_date
    cleaned_df = cleaned_df.withColumn(
        "crawl_date_parsed",
        when(col("crawl_date").isNotNull(),
             to_date(col("crawl_date"), "yyyy-MM-dd")).otherwise(None)
    )
    
    # Validate required fields
    cleaned_df = cleaned_df.filter(
        (col("product_id").isNotNull()) &
        (col("product_name").isNotNull()) &
        (col("price").isNotNull())
    )
    
    return cleaned_df


def process_shopee_data(df):
    """Process and clean Shopee data"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Shopee data is in array format, explode if needed
    # Check if data is already an array or if it's wrapped
    if "itemid" in df.columns:
        # Already flattened
        cleaned_df = df
    elif df.schema and len(df.schema.fields) == 1 and isinstance(df.schema.fields[0].dataType, ArrayType):
        # Data is an array, explode it
        array_col = df.columns[0]
        cleaned_df = df.select(explode(col(array_col)).alias("item"))
        cleaned_df = cleaned_df.select("item.*")
    else:
        # Try to find array column or use as is
        cleaned_df = df
    
    # Select and rename columns
    cleaned_df = cleaned_df.select(
        col("itemid").alias("product_id"),
        col("shopid").alias("shop_id"),
        col("name").alias("product_name"),
        col("price").alias("price"),
        col("price_min").alias("price_min"),
        col("price_max").alias("price_max"),
        col("sold").alias("sold_count"),
        col("historical_sold").alias("historical_sold_count"),
        col("stock").alias("stock_quantity"),
        col("rating").alias("rating"),
        col("liked_count").alias("liked_count"),
        col("image").alias("image_url"),
        col("link").alias("product_url"),
        col("brand").alias("brand"),
        col("shop_location").alias("shop_location"),
        col("keyword").alias("keyword"),
        col("crawled_at").alias("crawled_at"),
        lit("shopee").alias("platform"),
        current_timestamp().alias("processed_at")
    )
    
    # Clean text fields
    cleaned_df = clean_text_field(cleaned_df, "product_name")
    cleaned_df = clean_text_field(cleaned_df, "brand")
    cleaned_df = clean_text_field(cleaned_df, "shop_location")
    cleaned_df = clean_text_field(cleaned_df, "keyword")
    
    # Normalize prices
    cleaned_df = cleaned_df.withColumn(
        "price",
        when(col("price").isNotNull(), col("price").cast("int")).otherwise(None)
    )
    cleaned_df = cleaned_df.withColumn(
        "price_min",
        when(col("price_min").isNotNull(), col("price_min").cast("int")).otherwise(None)
    )
    cleaned_df = cleaned_df.withColumn(
        "price_max",
        when(col("price_max").isNotNull(), col("price_max").cast("int")).otherwise(None)
    )
    
    # Parse crawled_at timestamp
    cleaned_df = cleaned_df.withColumn(
        "crawled_at",
        when(col("crawled_at").isNotNull(),
             to_timestamp(col("crawled_at"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")).otherwise(None)
    )
    
    # Validate required fields
    cleaned_df = cleaned_df.filter(
        (col("product_id").isNotNull()) &
        (col("product_name").isNotNull()) &
        (col("price").isNotNull())
    )
    
    return cleaned_df


def process_tiki_data(df):
    """Process and clean Tiki data"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Select and rename columns
    cleaned_df = df.select(
        col("id").alias("product_id"),
        col("master_id").alias("master_id"),
        col("sku").alias("sku"),
        col("name").alias("product_name"),
        col("price").alias("price"),
        col("list_price").alias("list_price"),
        col("original_price").alias("original_price"),
        col("discount").alias("discount_amount"),
        col("discount_rate").alias("discount_percentage"),
        col("rating_average").alias("rating"),
        col("review_count").alias("review_count"),
        col("favourite_count").alias("favourite_count"),
        col("thumbnail_url").alias("image_url"),
        col("short_url").alias("product_url"),
        col("short_description").alias("short_description"),
        col("description").alias("description"),
        col("inventory_status").alias("inventory_status"),
        col("stock_item.qty").alias("stock_quantity"),
        col("current_seller.name").alias("seller_name"),
        col("current_seller.price").alias("seller_price"),
        col("current_seller.store_id").alias("store_id"),
        col("categories.name").alias("category_name"),
        col("day_ago_created").alias("days_since_created"),
        col("all_time_quantity_sold").alias("total_sold"),
        lit("tiki").alias("platform"),
        current_timestamp().alias("processed_at")
    )
    
    # Clean text fields
    cleaned_df = clean_text_field(cleaned_df, "product_name")
    cleaned_df = clean_text_field(cleaned_df, "short_description")
    cleaned_df = clean_text_field(cleaned_df, "description")
    cleaned_df = clean_text_field(cleaned_df, "seller_name")
    cleaned_df = clean_text_field(cleaned_df, "category_name")
    
    # Normalize prices
    cleaned_df = cleaned_df.withColumn(
        "price",
        when(col("price").isNotNull(), col("price").cast("int")).otherwise(None)
    )
    cleaned_df = cleaned_df.withColumn(
        "list_price",
        when(col("list_price").isNotNull(), col("list_price").cast("int")).otherwise(None)
    )
    cleaned_df = cleaned_df.withColumn(
        "original_price",
        when(col("original_price").isNotNull(), col("original_price").cast("int")).otherwise(None)
    )
    cleaned_df = cleaned_df.withColumn(
        "discount_amount",
        when(col("discount_amount").isNotNull(), col("discount_amount").cast("int")).otherwise(None)
    )
    
    # Validate required fields
    cleaned_df = cleaned_df.filter(
        (col("product_id").isNotNull()) &
        (col("product_name").isNotNull()) &
        (col("price").isNotNull())
    )
    
    return cleaned_df


def process_tiktok_data(df):
    """Process and clean TikTok data"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # TikTok data structure varies, handle both discover and keyword formats
    # For discover format with seoBizItemInfoList
    if "seoBizItemInfoList" in df.columns:
        cleaned_df = df.select(explode(col("seoBizItemInfoList")).alias("item"))
        cleaned_df = cleaned_df.select(
            col("item.itemId").alias("product_id"),
            col("item.customTdk.title").alias("product_name"),
            col("item.customTdk.description").alias("description"),
            col("item.customTdk.keywords").alias("keywords"),
            lit("tiktok").alias("platform"),
            current_timestamp().alias("processed_at")
        )
    # For keyword format
    elif "keyword" in df.columns:
        cleaned_df = df.select(
            col("keyword").alias("keyword"),
            col("links").alias("links"),
            col("crawled_at").alias("crawled_at"),
            lit("tiktok").alias("platform"),
            current_timestamp().alias("processed_at")
        )
        # Parse crawled_at timestamp
        cleaned_df = cleaned_df.withColumn(
            "crawled_at",
            when(col("crawled_at").isNotNull(),
                 to_timestamp(col("crawled_at"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")).otherwise(None)
        )
    else:
        # Try to extract common fields
        cleaned_df = df.select(
            lit("tiktok").alias("platform"),
            current_timestamp().alias("processed_at")
        )
    
    # Clean text fields
    if "product_name" in cleaned_df.columns:
        cleaned_df = clean_text_field(cleaned_df, "product_name")
    if "description" in cleaned_df.columns:
        cleaned_df = clean_text_field(cleaned_df, "description")
    if "keyword" in cleaned_df.columns:
        cleaned_df = clean_text_field(cleaned_df, "keyword")
    
    return cleaned_df


def read_json_from_s3(platform, s3_path):
    """Read JSON files from S3 for a specific platform"""
    platform_path = f"{s3_path}{platform}/"
    
    try:
        # For Amazon, product_list is organized as <keyword>/date.json with array format
        if platform == "amazon":
            # Read from product_list directory only
            product_list_path = f"{platform_path}product_list/"
            print(f"Reading Amazon product_list from: {product_list_path}")
            
            try:
                # Read JSON files - Amazon files contain arrays of products
                dynamic_frame = glueContext.create_dynamic_frame.from_options(
                    connection_type="s3",
                    connection_options={"paths": [product_list_path], "recurse": True},
                    format="json"
                )
                
                # Convert to DataFrame
                df = dynamic_frame.toDF()
                
                # Amazon product_list files are arrays, need to explode
                if df.count() > 0:
                    schema = df.schema
                    # Check if we have array structure
                    if len(schema.fields) == 1:
                        field = schema.fields[0]
                        if isinstance(field.dataType, ArrayType):
                            # Explode the array to get individual products
                            array_col = field.name
                            df = df.select(explode(col(array_col)).alias("product"))
                            df = df.select("product.*")
                    # If data is already in row format but wrapped, try to unwrap
                    elif "asin" not in df.columns and len(df.columns) > 0:
                        # Try to find nested structure
                        for col_name in df.columns:
                            try:
                                # Check if this column contains struct/array
                                sample = df.select(col_name).limit(1).collect()
                                if sample and len(sample) > 0:
                                    val = sample[0][col_name]
                                    if isinstance(val, list) and len(val) > 0:
                                        df = df.select(explode(col(col_name)).alias("product"))
                                        df = df.select("product.*")
                                        break
                            except:
                                continue
                
                return df
            except Exception as e:
                print(f"Error reading Amazon product_list: {str(e)}")
                import traceback
                traceback.print_exc()
                return None
        
        # For other platforms, use original logic
        # Read JSON files - Glue will handle both object and array formats
        dynamic_frame = glueContext.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [platform_path], "recurse": True},
            format="json"
        )
        
        # Convert to DataFrame
        df = dynamic_frame.toDF()
        
        # For Shopee, data comes as array of objects, need to explode
        if platform == "shopee" and df.count() > 0:
            # Check schema to see if we have array structure
            schema = df.schema
            # If we have a single column that might be an array, try to explode
            if len(schema.fields) == 1:
                field = schema.fields[0]
                if isinstance(field.dataType, ArrayType):
                    # Explode the array
                    array_col = field.name
                    df = df.select(explode(col(array_col)).alias("item"))
                    df = df.select("item.*")
            # If data is already in row format but wrapped, try to unwrap
            elif "itemid" not in df.columns and len(df.columns) > 0:
                # Try to find nested structure
                for col_name in df.columns:
                    try:
                        # Check if this column contains struct/array
                        sample = df.select(col_name).limit(1).collect()
                        if sample and len(sample) > 0:
                            val = sample[0][col_name]
                            if isinstance(val, list) and len(val) > 0:
                                df = df.select(explode(col(col_name)).alias("item"))
                                df = df.select("item.*")
                                break
                    except:
                        continue
        
        return df
    except Exception as e:
        print(f"Error reading {platform} data: {str(e)}")
        import traceback
        traceback.print_exc()
        return None


def read_log_files_from_s3(platform, s3_path):
    """Read log files from S3 for a specific platform"""
    # Ensure path ends with /
    if not s3_path.endswith('/'):
        s3_path = s3_path + '/'
    
    # Log files can be in different locations per platform
    log_paths = []
    log_formats = {}  # Track format per path
    
    if platform == "amazon":
        # Amazon logs are JSON files
        log_paths = [f"{s3_path}{platform}/log/"]
        log_formats[f"{s3_path}{platform}/log/"] = "json"
    elif platform == "tiktok":
        log_paths = [f"{s3_path}{platform}/log/"]
        log_formats[f"{s3_path}{platform}/log/"] = "text"
    elif platform == "tiki":
        log_paths = [f"{s3_path}{platform}/txt/"]
        log_formats[f"{s3_path}{platform}/txt/"] = "text"
    elif platform == "shopee":
        log_paths = [f"{s3_path}{platform}/log/"]
        log_formats[f"{s3_path}{platform}/log/"] = "text"
    
    all_logs = []
    
    for log_path in log_paths:
        try:
            print(f"  Attempting to read from: {log_path}")
            log_format = log_formats.get(log_path, "text")
            
            if log_format == "json":
                # Read JSON files (Amazon)
                dynamic_frame = glueContext.create_dynamic_frame.from_options(
                    connection_type="s3",
                    connection_options={"paths": [log_path], "recurse": True},
                    format="json"
                )
                
                # Convert to DataFrame
                df = dynamic_frame.toDF()
                
                # Amazon log files contain arrays of log entries, need to explode
                if df.count() > 0:
                    schema = df.schema
                    # Check if we have array structure
                    if len(schema.fields) == 1:
                        field = schema.fields[0]
                        if isinstance(field.dataType, ArrayType):
                            # Explode the array to get individual log entries
                            array_col = field.name
                            df = df.select(explode(col(array_col)).alias("log_entry"))
                            df = df.select("log_entry.*")
                    # If data is already in row format but wrapped, try to unwrap
                    elif "timestamp" not in df.columns and len(df.columns) > 0:
                        # Try to find nested structure
                        for col_name in df.columns:
                            try:
                                # Check if this column contains struct/array
                                sample = df.select(col_name).limit(1).collect()
                                if sample and len(sample) > 0:
                                    val = sample[0][col_name]
                                    if isinstance(val, list) and len(val) > 0:
                                        df = df.select(explode(col(col_name)).alias("log_entry"))
                                        df = df.select("log_entry.*")
                                        break
                            except:
                                continue
                
                # Add a column to mark this as JSON format for parsing
                df = df.withColumn("log_format", lit("json"))
                
            else:
                # Read text files (other platforms)
                dynamic_frame = glueContext.create_dynamic_frame.from_options(
                    connection_type="s3",
                    connection_options={"paths": [log_path], "recurse": True},
                    format="text"
                )
                
                # Convert to DataFrame
                df = dynamic_frame.toDF()
                
                # Add a column to mark this as text format for parsing
                df = df.withColumn("log_format", lit("text"))
            
            row_count = df.count()
            print(f"  Successfully read {row_count} log records from {log_path} (format: {log_format})")
            
            if row_count > 0:
                all_logs.append(df)
            else:
                print(f"  Warning: No data found in {log_path}")
        except Exception as e:
            print(f"  Error reading log from {log_path}: {str(e)}")
            import traceback
            traceback.print_exc()
            continue
    
    if not all_logs:
        return None
    
    # Union all log dataframes
    if len(all_logs) == 1:
        return all_logs[0]
    else:
        result_df = all_logs[0]
        for df in all_logs[1:]:
            result_df = result_df.union(df)
        return result_df


def parse_log_data(df, platform):
    """Parse log data into structured format (handles both JSON and text formats)"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Check if we have log_format column to determine parsing method
    has_format_col = "log_format" in df.columns
    
    if has_format_col:
        # Check if we have JSON format logs (Amazon)
        json_logs = df.filter(col("log_format") == "json")
        text_logs = df.filter(col("log_format") == "text")
        
        parsed_json = None
        parsed_text = None
        
        # Parse JSON format logs (Amazon)
        if json_logs.count() > 0:
            parsed_json = parse_json_log_data(json_logs, platform)
        
        # Parse text format logs (other platforms)
        if text_logs.count() > 0:
            parsed_text = parse_text_log_data(text_logs, platform)
        
        # Combine results
        if parsed_json is not None and parsed_text is not None:
            return parsed_json.union(parsed_text)
        elif parsed_json is not None:
            return parsed_json
        elif parsed_text is not None:
            return parsed_text
        else:
            return None
    else:
        # Default to text parsing for backward compatibility
        return parse_text_log_data(df, platform)


def parse_json_log_data(df, platform):
    """Parse JSON format log data (Amazon)"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Check if required columns exist
    required_cols = ["timestamp", "level", "message"]
    missing_cols = [c for c in required_cols if c not in df.columns]
    if missing_cols:
        print(f"Warning: Missing columns in JSON log data: {missing_cols}")
        # Try to use available columns
        available_cols = df.columns
        print(f"Available columns: {available_cols}")
        return None
    
    # Amazon JSON logs have: timestamp, level, message
    parsed_df = df.select(
        col("timestamp").alias("timestamp_str"),
        col("level").alias("log_level"),
        col("message").alias("message")
    ).filter(col("timestamp_str").isNotNull())
    
    # Parse timestamp from format "2026-01-05 14:50:52"
    parsed_df = parsed_df.withColumn(
        "log_timestamp",
        when(col("timestamp_str").isNotNull(),
             to_timestamp(col("timestamp_str"), "yyyy-MM-dd HH:mm:ss")).otherwise(None)
    )
    
    # Extract information from message using regex patterns
    # Try to extract common patterns from Amazon log messages
    parsed_df = parsed_df.withColumn(
        "keyword",
        regexp_extract(col("message"), r"search\s+\d+/\d+:\s+([^,]+)", 1)
    ).withColumn(
        "product_id",
        regexp_extract(col("message"), r"product\s+\d+/\d+:\s+([A-Z0-9]+)", 1)
    ).withColumn(
        "asin",
        regexp_extract(col("message"), r"ASIN\s+([A-Z0-9]+)", 1)
    ).withColumn(
        "items",
        regexp_extract(col("message"), r"(\d+)\s+items?", 1)
    ).withColumn(
        "page",
        regexp_extract(col("message"), r"Page\s+(\d+)", 1)
    )
    
    # Add platform and processing timestamp
    parsed_df = parsed_df.withColumn("platform", lit(platform))
    parsed_df = parsed_df.withColumn("processed_at", current_timestamp())
    
    # Select final columns
    result_df = parsed_df.select(
        col("log_timestamp").alias("timestamp"),
        col("log_level").alias("level"),
        col("platform"),
        col("message"),
        lit(None).cast("int").alias("keyword_id"),
        col("keyword"),
        when(col("asin").isNotNull(), col("asin")).otherwise(col("product_id")).alias("product_id"),
        lit(None).cast("int").alias("links"),
        lit(None).cast("string").alias("s3_path"),
        lit(None).cast("int").alias("total_keywords"),
        when(col("page").isNotNull() & (col("page") != ""), col("page").cast("int")).otherwise(None).alias("page"),
        when(col("items").isNotNull() & (col("items") != ""), col("items").cast("int")).otherwise(None).alias("items"),
        col("processed_at")
    )
    
    # Filter out empty rows - keep rows with timestamp or level
    result_df = result_df.filter(
        (col("timestamp").isNotNull()) | (col("level").isNotNull())
    )
    
    return result_df


def parse_text_log_data(df, platform):
    """Parse text format log data (other platforms)"""
    if df is None or df.rdd.isEmpty():
        return None
    
    # Log format: [timestamp] LEVEL message | key=value | key=value
    # Extract timestamp, level, and message
    parsed_df = df.select(
        col("value").alias("log_line")
    ).filter(col("log_line").isNotNull())
    
    # Extract timestamp: [2026-01-03T06:20:39.080373] or [2026-01-03T06:20:39.080]
    parsed_df = parsed_df.withColumn(
        "timestamp_str",
        regexp_extract(col("log_line"), r'\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?)\]', 1)
    )
    
    # Extract level: DEBUG, INFO, ERROR, START, FINISH
    parsed_df = parsed_df.withColumn(
        "log_level",
        regexp_extract(col("log_line"), r'\]\s+(\w+)\s+', 1)
    )
    
    # Extract message part (after level)
    parsed_df = parsed_df.withColumn(
        "message",
        regexp_extract(col("log_line"), r'\]\s+\w+\s+(.*)', 1)
    )
    
    # Parse key-value pairs from message
    # Pattern: key=value | key=value
    parsed_df = parsed_df.withColumn(
        "keyword_id",
        regexp_extract(col("message"), r'keyword_id=(\d+)', 1)
    ).withColumn(
        "keyword",
        regexp_extract(col("message"), r"keyword='([^']+)'", 1)
    ).withColumn(
        "product_id",
        regexp_extract(col("message"), r'product_id=(\d+)', 1)
    ).withColumn(
        "links",
        regexp_extract(col("message"), r'links=(\d+)', 1)
    ).withColumn(
        "s3_path",
        regexp_extract(col("message"), r's3=([^\s|]+)', 1)
    ).withColumn(
        "total_keywords",
        regexp_extract(col("message"), r'total_keywords=(\d+)', 1)
    ).withColumn(
        "page",
        regexp_extract(col("message"), r'page=(\d+)', 1)
    ).withColumn(
        "items",
        regexp_extract(col("message"), r'items=(\d+)', 1)
    )
    
    # Convert timestamp - handle different microsecond precisions
    parsed_df = parsed_df.withColumn(
        "log_timestamp",
        when(col("timestamp_str").isNotNull(),
             when(col("timestamp_str").rlike(r'\.\d{6}'),
                  to_timestamp(col("timestamp_str"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))
             .when(col("timestamp_str").rlike(r'\.\d{3}'),
                  to_timestamp(col("timestamp_str"), "yyyy-MM-dd'T'HH:mm:ss.SSS"))
             .otherwise(to_timestamp(col("timestamp_str"), "yyyy-MM-dd'T'HH:mm:ss"))
        ).otherwise(None)
    )
    
    # Add platform and processing timestamp
    parsed_df = parsed_df.withColumn("platform", lit(platform))
    parsed_df = parsed_df.withColumn("processed_at", current_timestamp())
    
    # Select final columns
    result_df = parsed_df.select(
        col("log_timestamp").alias("timestamp"),
        col("log_level").alias("level"),
        col("platform"),
        col("message"),
        col("keyword_id"),
        col("keyword"),
        col("product_id"),
        col("links"),
        col("s3_path"),
        col("total_keywords"),
        col("page"),
        col("items"),
        col("processed_at")
    )
    
    # Filter out empty rows - keep rows with timestamp or level
    result_df = result_df.filter(
        (col("timestamp").isNotNull()) | (col("level").isNotNull())
    )
    
    return result_df


def process_logs(s3_bronze_path, s3_silver_path):
    """Process all log files from all platforms and write to single table"""
    print("\nProcessing logs from all platforms...")
    
    # Ensure paths end with /
    if not s3_bronze_path.endswith('/'):
        s3_bronze_path = s3_bronze_path + '/'
    if not s3_silver_path.endswith('/'):
        s3_silver_path = s3_silver_path + '/'
    
    all_logs_df = None
    
    for platform in PLATFORMS:
        print(f"\nReading logs from {platform}...")
        
        # Read log files
        log_df = read_log_files_from_s3(platform, s3_bronze_path)
        
        if log_df is None:
            print(f"  No log files found for {platform} - skipping")
            continue
        
        log_line_count = log_df.count()
        print(f"  Read {log_line_count} log lines from {platform}")
        
        if log_line_count == 0:
            print(f"  No log lines found for {platform} - skipping")
            continue
        
        # Parse log data
        print(f"  Parsing log data for {platform}...")
        parsed_df = parse_log_data(log_df, platform)
        
        if parsed_df is None or parsed_df.rdd.isEmpty():
            print(f"  No parsed log data for {platform} - skipping")
            continue
        
        parsed_count = parsed_df.count()
        print(f"  Parsed {parsed_count} log records from {platform}")
        
        # Combine with other platforms
        if all_logs_df is None:
            all_logs_df = parsed_df
        else:
            all_logs_df = all_logs_df.union(parsed_df)
    
    if all_logs_df is None or all_logs_df.rdd.isEmpty():
        print("No log data to write - skipping log processing")
        return
    
    print(f"\nTotal log records to write: {all_logs_df.count()}")
    
    # Write all logs to single unified table in silver layer
    # s3_silver_path already ends with /, so no need to add another /
    output_path = f"{s3_silver_path}logs/"
    print(f"Writing logs to: {output_path}")
    
    # Add partition by date (extract from timestamp)
    all_logs_df = all_logs_df.withColumn(
        "log_date",
        when(col("timestamp").isNotNull(), to_date(col("timestamp")))
        .otherwise(to_date(current_timestamp()))
    )
    
    # Ensure consistent schema across all platforms
    # Convert numeric fields to proper types
    all_logs_df = all_logs_df.withColumn(
        "keyword_id",
        when((col("keyword_id").isNotNull()) & (col("keyword_id") != ""),
             col("keyword_id").cast("int")).otherwise(None)
    ).withColumn(
        "product_id",
        when((col("product_id").isNotNull()) & (col("product_id") != ""),
             col("product_id").cast("int")).otherwise(None)
    ).withColumn(
        "links",
        when((col("links").isNotNull()) & (col("links") != ""),
             col("links").cast("int")).otherwise(None)
    ).withColumn(
        "total_keywords",
        when((col("total_keywords").isNotNull()) & (col("total_keywords") != ""),
             col("total_keywords").cast("int")).otherwise(None)
    ).withColumn(
        "page",
        when((col("page").isNotNull()) & (col("page") != ""),
             col("page").cast("int")).otherwise(None)
    ).withColumn(
        "items",
        when((col("items").isNotNull()) & (col("items") != ""),
             col("items").cast("int")).otherwise(None)
    )
    
    # Optimize: Coalesce to reduce number of output files
    num_partitions = max(1, int(all_logs_df.count() / 100000))
    all_logs_df = all_logs_df.coalesce(num_partitions)
    
    # Write to S3 in Parquet format - single unified table for all platforms
    all_logs_df.write \
        .mode("append") \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("parquet.block.size", "134217728") \
        .option("parquet.page.size", "1048576") \
        .option("parquet.enable.summary-metadata", "true") \
        .partitionBy("log_date", "platform") \
        .save(output_path)
    
    record_count = all_logs_df.count()
    print(f"\n{'='*60}")
    print(f"Successfully wrote {record_count} log records from all platforms")
    print(f"  - Output path: {output_path}")
    print(f"  - Format: parquet")
    print(f"  - Compression: snappy")
    print(f"  - Partitioned by: log_date, platform")
    print(f"  - All platforms combined into single unified table")
    print(f"{'='*60}")


def write_to_silver(df, platform, s3_path):
    """Write cleaned data to silver layer in Parquet format with optimization"""
    if df is None or df.rdd.isEmpty():
        print(f"No data to write for {platform}")
        return
    
    # Ensure path ends with /
    if not s3_path.endswith('/'):
        s3_path = s3_path + '/'
    
    output_path = f"{s3_path}{platform}/"
    
    # Add partition date if processed_at column exists
    partition_cols = []
    if "processed_at" in df.columns:
        df = df.withColumn("processing_date", to_date(col("processed_at")))
        partition_cols = ["processing_date"]
    
    # Optimize: Coalesce to reduce number of output files (better for query performance)
    # Target ~128MB per file (adjust based on data size)
    num_partitions = max(1, int(df.count() / 100000))  # ~100k records per partition
    df_coalesced = df.coalesce(num_partitions)
    
    # Write directly using PySpark DataFrame for better control and optimization
    # Parquet format with Snappy compression for optimal storage
    writer = df_coalesced.write \
        .mode("overwrite") \
        .format("parquet") \
        .option("compression", "snappy") \
        .option("parquet.block.size", "134217728") \
        .option("parquet.page.size", "1048576") \
        .option("parquet.enable.summary-metadata", "true")
    
    # Add partitioning if date column exists
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    
    # Write to S3
    writer.save(output_path)
    
    record_count = df.count()
    print(f"Successfully wrote {record_count} records for {platform} to {output_path} in Parquet format")
    print(f"  - Compression: snappy")
    print(f"  - Partitioned by: {partition_cols if partition_cols else 'none'}")
    print(f"  - Format: parquet")


def main():
    """Main ETL process"""
    print(f"Starting ETL job: {args['JOB_NAME']}")
    print(f"Bronze path: {S3_BRONZE_PATH}")
    print(f"Silver path: {S3_SILVER_PATH}")
    
    # Process each platform
    for platform in PLATFORMS:
        print(f"\nProcessing {platform}...")
        
        # Read data from bronze layer
        df = read_json_from_s3(platform, S3_BRONZE_PATH)
        
        if df is None:
            print(f"No data found for {platform}")
            continue
        
        print(f"Read {df.count()} records for {platform}")
        
        # Process and clean data based on platform
        if platform == "amazon":
            cleaned_df = process_amazon_data(df)
        elif platform == "shopee":
            cleaned_df = process_shopee_data(df)
        elif platform == "tiki":
            cleaned_df = process_tiki_data(df)
        elif platform == "tiktok":
            cleaned_df = process_tiktok_data(df)
        else:
            print(f"Unknown platform: {platform}")
            continue
        
        if cleaned_df is not None:
            print(f"Cleaned {cleaned_df.count()} records for {platform}")
            
            # Write to silver layer
            write_to_silver(cleaned_df, platform, S3_SILVER_PATH)
        else:
            print(f"No cleaned data for {platform}")
    
    # Process all logs and write to single table
    process_logs(S3_BRONZE_PATH, S3_SILVER_PATH)
    
    print("\nETL job completed successfully!")
    job.commit()


if __name__ == "__main__":
    main()