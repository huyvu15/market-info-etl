"""
AWS Glue ETL Script: Silver to Gold Layer
Aggregates data from silver layer to create insights and dashboard-ready data
Creates multiple insight tables for analytics and reporting
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.functions import (
    col, when, lit, current_timestamp, to_date, date_format,
    sum as spark_sum, count, countDistinct, avg, min as spark_min, max as spark_max,
    collect_list, collect_set, first, last, desc, asc,
    window, hour, dayofweek, month, year, quarter, 
    regexp_replace, trim, lower, upper, split, explode,
    row_number, dense_rank, percent_rank, lag, lead
)
from pyspark.sql.window import Window
from datetime import datetime, timedelta

# Initialize Glue context
args = getResolvedOptions(sys.argv, [
    'JOB_NAME', 
    'S3_SILVER_PATH', 
    'S3_GOLD_PATH',
    'GLUE_DATABASE'
])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configuration
S3_SILVER_PATH = args['S3_SILVER_PATH']
S3_GOLD_PATH = args['S3_GOLD_PATH']
GLUE_DATABASE = args.get('GLUE_DATABASE', 'market_info_silver')
PLATFORMS = ['amazon', 'shopee', 'tiki', 'tiktok']


def get_col(df, name, cast_type=None):
    """Safely get column; if missing, return NULL (optionally cast)."""
    if name in df.columns:
        c = col(name)
        return c.cast(cast_type) if cast_type else c
    return lit(None).cast(cast_type) if cast_type else lit(None)


def ensure_string_id(df, col_name="product_id"):
    """Ensure ID column is a string, flattening struct<int,long> if needed."""
    from pyspark.sql.types import StructType
    if col_name not in df.columns:
        return lit(None).cast("string")
    dt = df.schema[col_name].dataType
    # If it's a struct like struct<int:int,long:bigint>, try to pick a numeric field
    if isinstance(dt, StructType):
        field_names = [f.name for f in dt.fields]
        if "int" in field_names:
            return col(f"{col_name}.int").cast("string")
        if "long" in field_names:
            return col(f"{col_name}.long").cast("string")
        # Fallback: cast whole struct to string
        return col(col_name).cast("string")
    # Simple type: just cast to string
    return col(col_name).cast("string")


def rating_to_double(df, col_name="rating"):
    """Extract numeric rating even when rating is a struct."""
    from pyspark.sql.types import StructType, DoubleType, IntegerType, LongType, FloatType, ShortType, DecimalType
    if col_name not in df.columns:
        return lit(None).cast("double")
    dt = df.schema[col_name].dataType
    if isinstance(dt, StructType):
        # Try common field names
        candidates = ["rating", "rating_star", "star", "score", "average", "avg_rating"]
        for field in dt.fields:
            if field.name.lower() in candidates and isinstance(field.dataType, (DoubleType, FloatType, IntegerType, LongType, ShortType, DecimalType)):
                return col(f"{col_name}.{field.name}").cast("double")
        # Otherwise pick the first numeric field
        for field in dt.fields:
            if isinstance(field.dataType, (DoubleType, FloatType, IntegerType, LongType, ShortType, DecimalType)):
                return col(f"{col_name}.{field.name}").cast("double")
        return lit(None).cast("double")
    # If already numeric-like, cast
    return col(col_name).cast("double")


def read_from_glue_table(database, table_name):
    """Read data from Glue catalog table"""
    try:
        dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
            database=database,
            table_name=table_name
        )
        return dynamic_frame.toDF()
    except Exception as e:
        print(f"Error reading table {database}.{table_name}: {str(e)}")
        return None


def read_parquet_from_s3(s3_path):
    """Read Parquet files directly from S3"""
    try:
        df = spark.read.parquet(s3_path)
        return df
    except Exception as e:
        print(f"Error reading Parquet from {s3_path}: {str(e)}")
        return None


def create_unified_products_table():
    """Create unified products table from all platforms"""
    print("\n" + "="*60)
    print("Creating unified products table...")
    print("="*60)
    
    all_products = None
    
    for platform in PLATFORMS:
        print(f"\nReading {platform} products...")
        
        # Try to read from Glue table first, fallback to S3
        df = read_from_glue_table(GLUE_DATABASE, f"{platform}_products")
        
        if df is None or df.rdd.isEmpty():
            # Fallback to direct S3 read
            s3_path = f"{S3_SILVER_PATH}{platform}/"
            df = read_parquet_from_s3(s3_path)
        
        if df is None or df.rdd.isEmpty():
            print(f"  No data found for {platform}")
            continue
        
        print(f"  Found {df.count()} records for {platform}")
        
        # Standardize columns across platforms
        # Handle Amazon-specific fields
        if platform == "amazon":
            standardized_df = df.select(
                ensure_string_id(df, "product_id").alias("product_id"),
                col("product_name").alias("product_name"),
                col("price").alias("price"),
                col("platform").alias("platform"),
                rating_to_double(df, "rating").alias("rating"),
                when(col("review_count").isNotNull(), col("review_count")).otherwise(None).alias("review_count"),
                when(col("image_url").isNotNull(), col("image_url")).otherwise(None).alias("image_url"),
                when(col("product_url").isNotNull(), col("product_url")).otherwise(None).alias("product_url"),
                when(col("category_name").isNotNull(), col("category_name")).otherwise(col("keyword")).alias("category_name"),
                when(col("keyword").isNotNull(), col("keyword")).otherwise(None).alias("keyword"),
                # Amazon silver schema không có cột 'brand', dùng manufacturer làm brand chuẩn hoá
                when(col("manufacturer").isNotNull(), col("manufacturer")).otherwise(None).alias("brand"),
                when(col("manufacturer").isNotNull(), col("manufacturer")).otherwise(None).alias("manufacturer"),
                # Amazon silver schema: store từ bronze được map thành seller_name, không có cột store
                when(col("seller_name").isNotNull(), col("seller_name")).otherwise(None).alias("seller_name"),
                # Amazon silver schema không có stock_quantity, gán NULL để giữ schema chung
                lit(None).cast("int").alias("stock_quantity"),
                when(col("country_of_origin").isNotNull(), col("country_of_origin")).otherwise(None).alias("country_of_origin"),
                when(col("best_sellers_rank").isNotNull(), col("best_sellers_rank")).otherwise(None).alias("best_sellers_rank"),
                when(col("color").isNotNull(), col("color")).otherwise(None).alias("color"),
                when(col("dimension").isNotNull(), col("dimension")).otherwise(None).alias("dimension"),
                when(col("item_weight").isNotNull(), col("item_weight")).otherwise(None).alias("item_weight"),
                when(col("coupon_discount_value").isNotNull(), col("coupon_discount_value")).otherwise(None).alias("coupon_discount"),
                when(col("crawl_date_parsed").isNotNull(), col("crawl_date_parsed")).otherwise(to_date(current_timestamp())).alias("processing_date"),
                when(col("processed_at").isNotNull(), col("processed_at")).otherwise(current_timestamp()).alias("processed_at")
            )
        elif platform == "shopee":
            # Shopee schema từ bronze->silver: không có review_count, manufacturer, country_of_origin...
            # Chuẩn hoá về cùng 22 cột như Amazon
            standardized_df = df.select(
                ensure_string_id(df, "product_id").alias("product_id"),
                col("product_name").alias("product_name"),
                col("price").alias("price"),
                col("platform").alias("platform"),
                rating_to_double(df, "rating").alias("rating"),
                lit(None).cast("int").alias("review_count"),
                get_col(df, "image_url").alias("image_url"),
                get_col(df, "product_url").alias("product_url"),
                lit(None).cast("string").alias("category_name"),
                get_col(df, "keyword").alias("keyword"),
                get_col(df, "brand").alias("brand"),
                get_col(df, "manufacturer").alias("manufacturer"),
                get_col(df, "seller_name").alias("seller_name"),
                get_col(df, "stock_quantity", "int").alias("stock_quantity"),
                get_col(df, "country_of_origin").alias("country_of_origin"),
                get_col(df, "best_sellers_rank").alias("best_sellers_rank"),
                get_col(df, "color").alias("color"),
                get_col(df, "dimension").alias("dimension"),
                get_col(df, "item_weight").alias("item_weight"),
                get_col(df, "coupon_discount_value", "double").alias("coupon_discount"),
                get_col(df, "processing_date", "date").alias("processing_date"),
                get_col(df, "processed_at", "timestamp").alias("processed_at")
            )
        elif platform == "tiktok":
            # TikTok schema thay đổi, map tối đa sang 22 cột chung
            standardized_df = df.select(
                ensure_string_id(df, "product_id").alias("product_id"),
                get_col(df, "product_name").alias("product_name"),
                get_col(df, "price").alias("price"),
                col("platform").alias("platform"),
                rating_to_double(df, "rating").alias("rating"),
                lit(None).cast("int").alias("review_count"),
                get_col(df, "image_url").alias("image_url"),
                get_col(df, "product_url").alias("product_url"),
                get_col(df, "category_name").alias("category_name"),
                get_col(df, "keyword").alias("keyword"),
                get_col(df, "brand").alias("brand"),
                get_col(df, "manufacturer").alias("manufacturer"),
                get_col(df, "seller_name").alias("seller_name"),
                get_col(df, "stock_quantity", "int").alias("stock_quantity"),
                get_col(df, "country_of_origin").alias("country_of_origin"),
                get_col(df, "best_sellers_rank").alias("best_sellers_rank"),
                get_col(df, "color").alias("color"),
                get_col(df, "dimension").alias("dimension"),
                get_col(df, "item_weight").alias("item_weight"),
                get_col(df, "coupon_discount_value", "double").alias("coupon_discount"),
                get_col(df, "processing_date", "date").alias("processing_date"),
                get_col(df, "processed_at", "timestamp").alias("processed_at")
            )
        else:
            # Các platform khác (ví dụ Tiki) cũng chuẩn hoá về 22 cột chung
            standardized_df = df.select(
                ensure_string_id(df, "product_id").alias("product_id"),
                col("product_name").alias("product_name"),
                col("price").alias("price"),
                col("platform").alias("platform"),
                rating_to_double(df, "rating").alias("rating"),
                get_col(df, "review_count", "int").alias("review_count"),
                get_col(df, "image_url").alias("image_url"),
                get_col(df, "product_url").alias("product_url"),
                get_col(df, "category_name").alias("category_name"),
                get_col(df, "keyword").alias("keyword"),
                get_col(df, "brand").alias("brand"),
                get_col(df, "manufacturer").alias("manufacturer"),
                get_col(df, "seller_name").alias("seller_name"),
                get_col(df, "stock_quantity", "int").alias("stock_quantity"),
                get_col(df, "country_of_origin").alias("country_of_origin"),
                get_col(df, "best_sellers_rank").alias("best_sellers_rank"),
                get_col(df, "color").alias("color"),
                get_col(df, "dimension").alias("dimension"),
                get_col(df, "item_weight").alias("item_weight"),
                get_col(df, "coupon_discount_value", "double").alias("coupon_discount"),
                get_col(df, "processing_date", "date").alias("processing_date"),
                get_col(df, "processed_at", "timestamp").alias("processed_at")
            )
        
        if all_products is None:
            all_products = standardized_df
        else:
            all_products = all_products.union(standardized_df)
    
    if all_products is None or all_products.rdd.isEmpty():
        print("\nNo products data to process")
        return None
    
    print(f"\nUnified products table created with {all_products.count()} records")
    return all_products


def create_platform_summary(unified_df):
    """Create platform-level summary statistics"""
    print("\nCreating platform summary...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    summary_df = unified_df.groupBy("platform", "processing_date").agg(
        count("*").alias("total_products"),
        count(when(col("price").isNotNull() & (col("price") > 0), 1)).alias("products_with_price"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("max_price"),
        count(when(col("rating").isNotNull() & (col("rating") > 0), 1)).alias("products_with_rating"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews"),
        count(when(col("review_count").isNotNull() & (col("review_count") > 0), 1)).alias("products_with_reviews"),
        spark_sum(when(col("stock_quantity").isNotNull(), col("stock_quantity")).otherwise(0)).alias("total_stock"),
        countDistinct("category_name").alias("unique_categories"),
        countDistinct("brand").alias("unique_brands"),
        countDistinct("keyword").alias("unique_keywords")
    ).withColumn(
        "price_range",
        col("max_price") - col("min_price")
    ).withColumn(
        "avg_reviews_per_product",
        when(col("products_with_reviews") > 0, col("total_reviews") / col("products_with_reviews")).otherwise(None)
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return summary_df


def create_category_insights(unified_df):
    """Create category-level insights"""
    print("\nCreating category insights...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    category_df = unified_df.filter(col("category_name").isNotNull() & (col("category_name") != ""))
    
    if category_df.rdd.isEmpty():
        return None
    
    category_insights = category_df.groupBy("platform", "category_name", "processing_date").agg(
        count("*").alias("product_count"),
        count(when(col("price").isNotNull() & (col("price") > 0), 1)).alias("products_with_price"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("max_price"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews"),
        countDistinct("brand").alias("unique_brands"),
        countDistinct("product_id").alias("unique_products")
    ).withColumn(
        "price_range",
        col("max_price") - col("min_price")
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return category_insights


def create_keyword_insights(unified_df):
    """Create keyword-level insights"""
    print("\nCreating keyword insights...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    keyword_df = unified_df.filter(col("keyword").isNotNull() & (col("keyword") != ""))
    
    if keyword_df.rdd.isEmpty():
        return None
    
    keyword_insights = keyword_df.groupBy("platform", "keyword", "processing_date").agg(
        count("*").alias("product_count"),
        countDistinct("product_id").alias("unique_products"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("max_price"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews"),
        countDistinct("brand").alias("unique_brands")
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return keyword_insights


def create_price_comparison(unified_df):
    """Create price comparison insights across platforms"""
    print("\nCreating price comparison...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    price_comparison = unified_df.filter(
        (col("product_name").isNotNull()) &
        (col("price").isNotNull()) &
        (col("price") > 0)
    ).groupBy("product_name", "processing_date").agg(
        count("*").alias("platform_count"),
        collect_list("platform").alias("platforms"),
        collect_list("price").alias("prices"),
        collect_list("product_id").alias("product_ids"),
        spark_min("price").alias("min_price"),
        spark_max("price").alias("max_price"),
        avg("price").alias("avg_price"),
        collect_list("product_url").alias("product_urls")
    ).filter(
        col("platform_count") > 1  # Only products available on multiple platforms
    ).withColumn(
        "price_difference",
        col("max_price") - col("min_price")
    ).withColumn(
        "price_variance_percent",
        when(col("avg_price") > 0, (col("price_difference") / col("avg_price")) * 100).otherwise(None)
    ).withColumn(
        "best_price_platform",
        when(col("min_price") == col("prices")[0], col("platforms")[0])
        .when(col("min_price") == col("prices")[1], col("platforms")[1])
        .when(col("min_price") == col("prices")[2], col("platforms")[2])
        .otherwise(col("platforms")[3])
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return price_comparison


def create_top_products(unified_df, top_n=100):
    """Create top products by various metrics"""
    print(f"\nCreating top {top_n} products...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    # Top products by review count
    # NOTE: dùng ngoặc rõ ràng để tránh Spark hiểu sai ưu tiên toán tử,
    # gây ra lỗi kiểu dữ liệu trong biểu thức filter
    top_by_reviews = unified_df.filter(
        (col("review_count").isNotNull()) &
        (col("review_count") > 0)
    ).orderBy(desc("review_count")).limit(top_n).select(
        col("product_id"),
        col("product_name"),
        col("platform"),
        col("price"),
        col("rating"),
        col("review_count"),
        col("product_url"),
        col("image_url"),
        col("category_name"),
        col("brand"),
        lit("review_count").alias("ranking_metric"),
        col("processing_date")
    )
    
    # Top products by rating (with minimum reviews)
    top_by_rating = unified_df.filter(
        (col("rating").isNotNull()) &
        (col("rating") > 0) &
        (col("review_count") >= 10)  # At least 10 reviews
    ).orderBy(desc("rating"), desc("review_count")).limit(top_n).select(
        col("product_id"),
        col("product_name"),
        col("platform"),
        col("price"),
        col("rating"),
        col("review_count"),
        col("product_url"),
        col("image_url"),
        col("category_name"),
        col("brand"),
        lit("rating").alias("ranking_metric"),
        col("processing_date")
    )
    
    # Top products by price (most expensive)
    top_by_price = unified_df.filter(
        (col("price").isNotNull()) &
        (col("price") > 0)
    ).orderBy(desc("price")).limit(top_n).select(
        col("product_id"),
        col("product_name"),
        col("platform"),
        col("price"),
        col("rating"),
        col("review_count"),
        col("product_url"),
        col("image_url"),       
        col("category_name"),
        col("brand"),
        lit("price").alias("ranking_metric"),
        col("processing_date")
    )
    
    # Combine top products
    top_products = top_by_reviews.union(top_by_rating).union(top_by_price).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return top_products


def create_daily_trends(unified_df):
    """Create daily trends and metrics"""
    print("\nCreating daily trends...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    daily_trends = unified_df.groupBy("platform", "processing_date").agg(
        count("*").alias("daily_product_count"),
        count(when(col("price").isNotNull() & (col("price") > 0), 1)).alias("products_with_price"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("daily_avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("daily_min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("daily_max_price"),
        count(when(col("rating").isNotNull() & (col("rating") > 0), 1)).alias("products_with_rating"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("daily_avg_rating"),
        spark_sum("review_count").alias("daily_total_reviews"),
        count(when(col("stock_quantity").isNotNull() & (col("stock_quantity") > 0), 1)).alias("products_in_stock"),
        countDistinct("category_name").alias("daily_unique_categories"),
        countDistinct("brand").alias("daily_unique_brands"),
        countDistinct("keyword").alias("daily_unique_keywords")
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return daily_trends


def create_brand_analysis(unified_df):
    """Create brand-level analysis"""
    print("\nCreating brand analysis...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    brand_df = unified_df.filter(col("brand").isNotNull() & (col("brand") != ""))
    
    if brand_df.rdd.isEmpty():
        return None
    
    brand_analysis = brand_df.groupBy("platform", "brand", "processing_date").agg(
        count("*").alias("product_count"),
        countDistinct("product_id").alias("unique_products"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("max_price"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews"),
        countDistinct("category_name").alias("categories_covered")
    ).orderBy(desc("product_count")).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return brand_analysis


def create_price_distribution(unified_df):
    """Create price distribution analysis"""
    print("\nCreating price distribution...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    price_df = unified_df.filter(col("price").isNotNull() & (col("price") > 0))
    
    if price_df.rdd.isEmpty():
        return None
    
    # Create price buckets
    price_distribution = price_df.withColumn(
        "price_bucket",
        when(col("price") < 10, "0-10")
        .when(col("price") < 25, "10-25")
        .when(col("price") < 50, "25-50")
        .when(col("price") < 100, "50-100")
        .when(col("price") < 200, "100-200")
        .when(col("price") < 500, "200-500")
        .when(col("price") < 1000, "500-1000")
        .otherwise("1000+")
    ).groupBy("platform", "price_bucket", "processing_date").agg(
        count("*").alias("product_count"),
        avg("price").alias("avg_price_in_bucket"),
        avg("rating").alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews")
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return price_distribution


def create_rating_analysis(unified_df):
    """Create rating distribution analysis"""
    print("\nCreating rating analysis...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    rating_df = unified_df.filter(col("rating").isNotNull() & (col("rating") > 0))
    
    if rating_df.rdd.isEmpty():
        return None
    
    # Create rating buckets
    rating_analysis = rating_df.withColumn(
        "rating_bucket",
        when(col("rating") < 2.0, "1-2")
        .when(col("rating") < 3.0, "2-3")
        .when(col("rating") < 4.0, "3-4")
        .when(col("rating") < 4.5, "4-4.5")
        .when(col("rating") < 5.0, "4.5-5")
        .otherwise("5")
    ).groupBy("platform", "rating_bucket", "processing_date").agg(
        count("*").alias("product_count"),
        avg("rating").alias("avg_rating_in_bucket"),
        spark_sum("review_count").alias("total_reviews"),
        avg("price").alias("avg_price")
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return rating_analysis


def create_platform_comparison(unified_df):
    """Create cross-platform comparison metrics"""
    print("\nCreating platform comparison...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    # Get latest date
    latest_date = unified_df.agg(spark_max("processing_date").alias("max_date")).collect()[0]["max_date"]
    latest_df = unified_df.filter(col("processing_date") == latest_date)
    
    platform_comparison = latest_df.groupBy("platform").agg(
        count("*").alias("total_products"),
        count(when(col("price").isNotNull() & (col("price") > 0), 1)).alias("products_with_price"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("max_price"),
        count(when(col("rating").isNotNull() & (col("rating") > 0), 1)).alias("products_with_rating"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("avg_rating"),
        spark_sum("review_count").alias("total_reviews"),
        countDistinct("category_name").alias("unique_categories"),
        countDistinct("brand").alias("unique_brands"),
        countDistinct("keyword").alias("unique_keywords")
    ).withColumn(
        "processing_date",
        lit(latest_date)
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    return platform_comparison


def create_trend_analysis(unified_df, days=7):
    """Create trend analysis over time"""
    print(f"\nCreating trend analysis (last {days} days)...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    # Get date range
    latest_date = unified_df.agg(spark_max("processing_date").alias("max_date")).collect()[0]["max_date"]
    cutoff_date = latest_date - timedelta(days=days)
    
    trend_df = unified_df.filter(
        col("processing_date") >= cutoff_date
    )
    
    if trend_df.rdd.isEmpty():
        return None
    
    trend_analysis = trend_df.groupBy("platform", "processing_date").agg(
        count("*").alias("daily_product_count"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("daily_avg_price"),
        spark_sum("review_count").alias("daily_total_reviews"),
        countDistinct("product_id").alias("daily_unique_products")
    ).orderBy("platform", "processing_date").withColumn(
        "updated_at",
        current_timestamp()
    )
    
    # Calculate day-over-day changes
    window_spec = Window.partitionBy("platform").orderBy("processing_date")
    trend_analysis = trend_analysis.withColumn(
        "prev_day_count",
        lag("daily_product_count", 1).over(window_spec)
    ).withColumn(
        "prev_day_price",
        lag("daily_avg_price", 1).over(window_spec)
    ).withColumn(
        "product_count_change",
        when(col("prev_day_count").isNotNull(), col("daily_product_count") - col("prev_day_count")).otherwise(None)
    ).withColumn(
        "price_change",
        when(col("prev_day_price").isNotNull(), col("daily_avg_price") - col("prev_day_price")).otherwise(None)
    ).withColumn(
        "price_change_percent",
        when(col("prev_day_price").isNotNull() & (col("prev_day_price") > 0), 
             (col("price_change") / col("prev_day_price")) * 100).otherwise(None)
    )
    
    return trend_analysis


def create_dashboard_summary(unified_df, logs_df=None):
    """Create overall dashboard summary"""
    print("\nCreating dashboard summary...")
    
    if unified_df is None or unified_df.rdd.isEmpty():
        return None
    
    # Get latest processing date
    latest_date = unified_df.agg(spark_max("processing_date").alias("max_date")).collect()[0]["max_date"]
    
    # Filter latest data
    latest_df = unified_df.filter(col("processing_date") == latest_date)
    
    dashboard_summary = latest_df.agg(
        count("*").alias("total_products"),
        count(when(col("price").isNotNull() & (col("price") > 0), 1)).alias("products_with_price"),
        countDistinct("platform").alias("total_platforms"),
        countDistinct("category_name").alias("total_categories"),
        countDistinct("brand").alias("total_brands"),
        countDistinct("keyword").alias("total_keywords"),
        avg(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("overall_avg_price"),
        spark_min(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("overall_min_price"),
        spark_max(when(col("price").isNotNull() & (col("price") > 0), col("price"))).alias("overall_max_price"),
        avg(when(col("rating").isNotNull() & (col("rating") > 0), col("rating"))).alias("overall_avg_rating"),
        spark_sum("review_count").alias("overall_total_reviews"),
        count(when(col("rating").isNotNull() & (col("rating") > 0), 1)).alias("products_with_rating")
    ).withColumn(
        "processing_date",
        lit(latest_date)
    ).withColumn(
        "updated_at",
        current_timestamp()
    )
    
    # Add log statistics if available
    if logs_df is not None and not logs_df.rdd.isEmpty():
        log_summary = logs_df.filter(col("log_date") == latest_date).agg(
            count("*").alias("total_log_entries"),
            countDistinct("platform").alias("platforms_with_logs"),
            count(when(col("level") == "ERROR", 1)).alias("error_count"),
            count(when(col("level") == "FINISH", 1)).alias("successful_crawls")
        )
        
        # Join log summary to dashboard summary
        dashboard_summary = dashboard_summary.crossJoin(log_summary)
    
    return dashboard_summary


def write_to_gold(df, table_name, s3_path):
    """Write aggregated data to gold layer"""
    if df is None or df.rdd.isEmpty():
        print(f"  No data to write for {table_name}")
        return
    
    # Ensure path ends with /
    if not s3_path.endswith('/'):
        s3_path = s3_path + '/'
    
    output_path = f"{s3_path}{table_name}/"
    
    # Add partition by date if processing_date exists
    partition_cols = []
    if "processing_date" in df.columns:
        partition_cols = ["processing_date"]
    elif "log_date" in df.columns:
        partition_cols = ["log_date"]
    
    # Optimize: Coalesce to reduce number of output files
    num_partitions = max(1, int(df.count() / 50000))  # ~50k records per partition for aggregated data
    df_coalesced = df.coalesce(num_partitions)
    
    # Write to S3 in Parquet format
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
    print(f"  ✓ Successfully wrote {record_count} records for {table_name}")
    print(f"    Output: {output_path}")
    print(f"    Format: parquet, Compression: snappy, Partitioned by: {partition_cols if partition_cols else 'none'}")


def main():
    """Main ETL process for Gold layer"""
    print("\n" + "="*80)
    print("Starting Gold Layer ETL job: " + args['JOB_NAME'])
    print("="*80)
    print(f"Silver path: {S3_SILVER_PATH}")
    print(f"Gold path: {S3_GOLD_PATH}")
    print(f"Glue database: {GLUE_DATABASE}")
    
    # Step 1: Create unified products table
    unified_products = create_unified_products_table()
    
    if unified_products is None or unified_products.rdd.isEmpty():
        print("\nNo products data available. Exiting.")
        job.commit()
        return
    
    # Step 2: Read logs data (optional)
    logs_df = None
    try:
        logs_df = read_from_glue_table(GLUE_DATABASE, "crawl_logs")
        if logs_df is None or logs_df.rdd.isEmpty():
            logs_s3_path = f"{S3_SILVER_PATH}logs/"
            logs_df = read_parquet_from_s3(logs_s3_path)
        if logs_df is not None:
            print(f"  Loaded {logs_df.count()} log records")
    except Exception as e:
        print(f"  Logs data not available: {str(e)}, continuing without it")
    
    # Step 3: Create various insights
    print("\n" + "="*80)
    print("Creating insights and aggregations...")
    print("="*80)
    
    insight_tables = {}
    
    # 1. Platform summary
    print("\n[1/12] Platform Summary")
    platform_summary = create_platform_summary(unified_products)
    if platform_summary is not None:
        write_to_gold(platform_summary, "platform_summary", S3_GOLD_PATH)
        insight_tables["platform_summary"] = platform_summary.count()
    
    # 2. Category insights
    print("\n[2/12] Category Insights")
    category_insights = create_category_insights(unified_products)
    if category_insights is not None:
        write_to_gold(category_insights, "category_insights", S3_GOLD_PATH)
        insight_tables["category_insights"] = category_insights.count()
    
    # 3. Keyword insights
    print("\n[3/12] Keyword Insights")
    keyword_insights = create_keyword_insights(unified_products)
    if keyword_insights is not None:
        write_to_gold(keyword_insights, "keyword_insights", S3_GOLD_PATH)
        insight_tables["keyword_insights"] = keyword_insights.count()
    
    # 4. Price comparison
    print("\n[4/12] Price Comparison")
    price_comparison = create_price_comparison(unified_products)
    if price_comparison is not None:
        write_to_gold(price_comparison, "price_comparison", S3_GOLD_PATH)
        insight_tables["price_comparison"] = price_comparison.count()
    
    # 5. Top products
    print("\n[5/12] Top Products")
    top_products = create_top_products(unified_products, top_n=100)
    if top_products is not None:
        write_to_gold(top_products, "top_products", S3_GOLD_PATH)
        insight_tables["top_products"] = top_products.count()
    
    # 6. Daily trends
    print("\n[6/12] Daily Trends")
    daily_trends = create_daily_trends(unified_products)
    if daily_trends is not None:
        write_to_gold(daily_trends, "daily_trends", S3_GOLD_PATH)
        insight_tables["daily_trends"] = daily_trends.count()
    
    # 7. Brand analysis
    print("\n[7/12] Brand Analysis")
    brand_analysis = create_brand_analysis(unified_products)
    if brand_analysis is not None:
        write_to_gold(brand_analysis, "brand_analysis", S3_GOLD_PATH)
        insight_tables["brand_analysis"] = brand_analysis.count()
    
    # 8. Price distribution
    print("\n[8/12] Price Distribution")
    price_distribution = create_price_distribution(unified_products)
    if price_distribution is not None:
        write_to_gold(price_distribution, "price_distribution", S3_GOLD_PATH)
        insight_tables["price_distribution"] = price_distribution.count()
    
    # 9. Rating analysis
    print("\n[9/12] Rating Analysis")
    rating_analysis = create_rating_analysis(unified_products)
    if rating_analysis is not None:
        write_to_gold(rating_analysis, "rating_analysis", S3_GOLD_PATH)
        insight_tables["rating_analysis"] = rating_analysis.count()
    
    # 10. Platform comparison
    print("\n[10/12] Platform Comparison")
    platform_comparison = create_platform_comparison(unified_products)
    if platform_comparison is not None:
        write_to_gold(platform_comparison, "platform_comparison", S3_GOLD_PATH)
        insight_tables["platform_comparison"] = platform_comparison.count()
    
    # 11. Trend analysis
    print("\n[11/12] Trend Analysis")
    trend_analysis = create_trend_analysis(unified_products, days=7)
    if trend_analysis is not None:
        write_to_gold(trend_analysis, "trend_analysis", S3_GOLD_PATH)
        insight_tables["trend_analysis"] = trend_analysis.count()
    
    # 12. Dashboard summary
    print("\n[12/12] Dashboard Summary")
    dashboard_summary = create_dashboard_summary(unified_products, logs_df)
    if dashboard_summary is not None:
        write_to_gold(dashboard_summary, "dashboard_summary", S3_GOLD_PATH)
        insight_tables["dashboard_summary"] = dashboard_summary.count()
    
    # Also write unified products table for easy querying
    print("\n[Bonus] Unified Products Table")
    write_to_gold(unified_products, "unified_products", S3_GOLD_PATH)
    insight_tables["unified_products"] = unified_products.count()
    
    # Summary
    print("\n" + "="*80)
    print("Gold Layer ETL job completed successfully!")
    print("="*80)
    print("\nCreated insight tables:")
    for table_name, record_count in insight_tables.items():
        print(f"  ✓ {table_name}: {record_count:,} records")
    print("\n" + "="*80)
    
    job.commit()


if __name__ == "__main__":
    main()
