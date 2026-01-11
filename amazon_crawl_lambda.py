import json
import time
import random
import requests
from datetime import datetime
import boto3
import psycopg2
from urllib.parse import urlparse
from bs4 import BeautifulSoup
import re

# =========================
# CONFIG
# =========================

S3_BUCKET = "market-info-datalake"
BASE_PREFIX = "amazon/json"


USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/137.0.0.0 Safari/537.36 Edg/137.0.0.0"
)

TIMEOUT = 30
MAX_PAGE = 5
MIN_DELAY = 5
MAX_DELAY = 10
PAGE_DELAY = 1
SLEEP_RANGE = (MIN_DELAY, MAX_DELAY)

s3 = boto3.client("s3")
session = requests.Session()

# =========================
# UTILS
# =========================

def today():
    return datetime.utcnow().strftime("%Y-%m-%d")


def s3_put_json(key, data):
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json"
    )


def sleep():
    time.sleep(random.uniform(*SLEEP_RANGE))


def write_log(message: str):
    date = today()
    key = f"amazon/log/{date}.txt"

    try:
        old = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read().decode()
    except s3.exceptions.NoSuchKey:
        old = ""

    new = old + f"[{datetime.utcnow().isoformat()}] {message}\n"

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=new.encode(),
        ContentType="text/plain"
    )


def clean_text(text):
    """Clean text from special characters"""
    if not text:
        return None
    return re.sub(r'[\u200e]', '', text.strip())


def extract_asin(url):
    """Extract ASIN from Amazon product URL"""
    if not url:
        return None
    pattern = r'/dp/([A-Z0-9]{10})'
    match = re.search(pattern, url)
    return match.group(1) if match else None

# =========================
# DB
# =========================

def get_db_connection():
    result = urlparse(DB_URL)
    return psycopg2.connect(
        dbname=result.path[1:],
        user=result.username,
        password=result.password,
        host=result.hostname,
        port=result.port,
        sslmode="require",
    )


def get_keywords_to_crawl(conn):
    sql = """
        SELECT id, keyword, last_crawled_at
        FROM keyword_search_crawl
        WHERE platform = 'amazon'
          AND (
                last_crawled_at IS NULL
                OR last_crawled_at <= NOW() - INTERVAL '7 days'
              )
        ORDER BY last_crawled_at NULLS FIRST
    """
    write_log(f"DEBUG SQL:\n{sql}")

    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()

    write_log(f"DEBUG fetched_keywords={len(rows)}")
    for r in rows:
        write_log(f"DEBUG keyword_id={r[0]} | keyword='{r[1]}' | last_crawled_at={r[2]}")

    return rows


def update_keyword_crawled_at(conn, keyword_id):
    cur = conn.cursor()
    cur.execute("""
        UPDATE keyword_search_crawl
        SET last_crawled_at = NOW()
        WHERE id = %s
    """, (keyword_id,))
    conn.commit()
    cur.close()

    write_log(f"DEBUG updated last_crawled_at | keyword_id={keyword_id}")

# =========================
# AMAZON API - Part 1: Search & Product List
# =========================

def get_headers(search_keyword=None):
    """Create headers for Amazon request with randomization"""
    if search_keyword:
        referer_url = f"https://www.amazon.com/s?k={search_keyword.replace(' ', '+').replace('&', '%26')}&ref=sr_pg_1"
    else:
        referer_url = "https://www.amazon.com/"

    # Add random headers to look more natural
    viewport_width = random.choice(['890', '1366', '1920'])
    dpr = random.choice(['1', '1.25', '1.5'])
    device_memory = random.choice(['4', '8', '16'])
    downlink = random.choice(['10', '5', '3'])
    ect = random.choice(['4g', '3g'])
    rtt = random.choice(['50', '100', '150'])

    return {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
        "Accept-Encoding": "gzip, deflate, br, zstd",
        "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
        "Referer": referer_url,
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-User": "?1",
        "Sec-Fetch-Dest": "document",
        "Sec-CH-UA": '"Microsoft Edge";v="137", "Chromium";v="137", "Not/A)Brand";v="24"',
        "Sec-CH-UA-Mobile": "?0",
        "Sec-CH-UA-Platform": '"Windows"',
        "Sec-CH-UA-Platform-Version": '"10.0.0"',
        "Viewport-Width": viewport_width,
        "Sec-CH-Viewport-Width": viewport_width,
        "DPR": dpr,
        "Device-Memory": device_memory,
        "Downlink": downlink,
        "ECT": ect,
        "RTT": rtt,
        "Cookie": "session-id=139-1850843-1586416; i18n-prefs=USD; ubid-main=134-8982362-6327259;",
        "Cache-Control": "max-age=0",
        "Connection": "keep-alive",
        "Pragma": "no-cache",
    }


def make_request(url, search_keyword=None, retry_count=0, max_retries=3):
    """Make request with retry mechanism"""
    if retry_count >= max_retries:
        write_log(f"ERROR Max retries reached for URL: {url}")
        return None

    try:
        # Random delay before each request
        delay = random.uniform(MIN_DELAY, MAX_DELAY)
        time.sleep(delay)

        response = session.get(
            url,
            headers=get_headers(search_keyword),
            timeout=TIMEOUT
        )

        if response.status_code == 200:
            return response
        elif response.status_code == 503:
            write_log(f"WARNING Got 503 error, retrying... (attempt {retry_count + 1}/{max_retries})")
            time.sleep(delay * 2)  # Increase delay when retry
            return make_request(url, search_keyword, retry_count + 1, max_retries)
        else:
            write_log(f"ERROR Unexpected status code: {response.status_code} for URL: {url}")
            return None

    except requests.exceptions.RequestException as e:
        write_log(f"ERROR Request failed: {str(e)}")
        time.sleep(delay * 2)
        return make_request(url, search_keyword, retry_count + 1, max_retries)


def build_search_url(keyword, page=1):
    """Build Amazon search URL from keyword"""
    encoded_keyword = keyword.replace(' ', '+').replace('&', '%26')
    if page == 1:
        return f"https://www.amazon.com/s?k={encoded_keyword}"
    else:
        return f"https://www.amazon.com/s?k={encoded_keyword}&page={page}"


def detect_layout(soup):
    """Automatically detect page layout"""
    # Try to find product items using data-asin attribute (most reliable)
    asin_items = soup.find_all('div', {'data-asin': True, 'data-component-type': 's-search-result'})
    if asin_items:
        write_log(f"DEBUG Detected layout: data-asin (found {len(asin_items)} items)")
        return {'type': 'data_asin', 'container': None, 'skip_first': False, 'items': asin_items}
    
    # Fallback to old layout patterns
    layout_patterns = [
        {'type': 'row', 'container': ('div', 'a-section a-spacing-small a-spacing-top-small'), 'skip_first': True},
        {'type': 'tiles', 'container': ('div', 'sg-col-4-of-24 sg-col-4-of-12 s-result-item s-asin sg-col-4-of-16 sg-col s-widget-spacing-small sg-col-4-of-20'), 'skip_first': False},
        {'type': 'tiles_onepage', 'container': ('div', 'sg-col-4-of-24 sg-col-4-of-12 s-result-item s-asin sg-col-4-of-16 AdHolder sg-col s-widget-spacing-small sg-col-4-of-20'), 'skip_first': False}
    ]
    for pattern in layout_patterns:
        tag, class_name = pattern['container']
        if soup.find(tag, class_name):
            write_log(f"DEBUG Detected layout: {pattern['type']}")
            return pattern
    write_log("WARNING Could not detect layout, using default (tiles)")
    return layout_patterns[1]


def _get_text(item, tag, class_name):
    """Helper to extract text from element"""
    element = item.find(tag, class_name)
    return clean_text(element.get_text()) if element else None


def _get_link(item):
    """Helper to extract product link"""
    link = item.find('a', 'a-link-normal')
    if link:
        href = link.get('href')
        if href:
            if href.startswith('http'):
                return href
            return f"https://www.amazon.com{href}"
    return None


def _get_rating(item):
    """Helper to extract rating"""
    rate = item.find('span', 'a-icon-alt')
    if rate:
        rating_text = rate.get_text()
        try:
            return rating_text.split()[0]  # Extract number from "4.5 out of 5 stars"
        except:
            return None
    return None


def extract_coupon(soup, item):
    """Extract coupon discount information"""
    coupon_element = item.find('span', class_='s-coupon-unclipped')
    if coupon_element:
        coupon_text = coupon_element.get_text(strip=True)
        if '%' in coupon_text:
            return coupon_text.split()[1]
        elif '$' in coupon_text:
            return coupon_text.split()[1]
    return '0'


def extract_image_link(soup, item):
    """Extract product image URL"""
    image_tag = item.find('img', class_='s-image')
    if image_tag and 'src' in image_tag.attrs:
        return image_tag['src']
    return None


def extract_product_info(soup, layout, search_keyword):
    """Extract product information from detected layout"""
    current_date = today()
    products = []
    
    write_log(f"DEBUG Extracting products for keyword: {search_keyword}")
    
    # Use pre-found items if available (data-asin layout)
    if layout.get('items'):
        items = layout['items']
        start_idx = 0
    else:
        tag, class_name = layout['container']
        items = soup.find_all(tag, class_name)
        start_idx = 1 if layout['skip_first'] else 0
    
    write_log(f"DEBUG Found {len(items)} items, starting from index {start_idx}")
    
    for item in items[start_idx:]:
        # Extract ASIN first (most reliable)
        asin = item.get('data-asin') if hasattr(item, 'get') else None
        if not asin:
            # Try to extract from link
            link = _get_link(item)
            asin = extract_asin(link) if link else None
        
        if not asin or asin == '':
            continue
        
        # Extract product name
        product_name = _get_text(item, 'a', 'a-link-normal s-underline-text s-underline-link-text s-link-style a-text-normal') or \
                      _get_text(item, 'h2', 'a-size-base-plus a-spacing-none a-color-base a-text-normal') or \
                      _get_text(item, 'h2', 'a-size-mini a-spacing-none a-color-base s-line-clamp-2') or \
                      _get_text(item, 'h2', 'a-size-mini a-spacing-none a-color-base s-line-clamp-4')
        
        # Extract price
        price = _get_text(item, 'span', 'a-offscreen')
        
        # Extract rating
        rating = _get_rating(item)
        
        # Extract review count
        review_elem = item.find('span', class_='a-size-base s-underline-text')
        review_count = clean_text(review_elem.get_text()) if review_elem else None
        
        # Extract link
        link = _get_link(item)
        
        # Extract image
        image_url = extract_image_link(soup, item)
        
        # Extract coupon
        coupon_discount = extract_coupon(soup, item)
        
        if product_name and asin:
            products.append({
                'id': asin,
                'asin': asin,
                'name': product_name,
                'price': price,
                'rating': rating,
                'review_count': review_count,
                'link': link,
                'image_url': image_url,
                'coupon_discount': coupon_discount,
                'department': 'Search Result',
                'sub_department': search_keyword,
                'date_added': current_date
            })
    
    write_log(f"DEBUG Extracted {len(products)} products from page")
    return products


def fetch_product_list(keyword, page):
    """Fetch product list from Amazon search results"""
    url = build_search_url(keyword, page)
    
    try:
        write_log(f"DEBUG Fetching page {page} for keyword: {keyword}")
        response = make_request(url, keyword)
        
        if not response:
            write_log(f"ERROR Failed to get response for keyword='{keyword}' | page={page}")
            return None
        
        # Check for CAPTCHA
        if "Enter the characters you see below" in response.text or "Type the characters you see in this image" in response.text:
            write_log(f"ERROR keyword='{keyword}' | CAPTCHA detected on page {page}")
            return None
        
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # Detect layout
        layout = detect_layout(soup)
        
        # Extract products
        products = extract_product_info(soup, layout, keyword)
        
        return products
    
    except Exception as e:
        write_log(f"ERROR keyword='{keyword}' | page={page} | {str(e)}")
        import traceback
        write_log(f"ERROR traceback: {traceback.format_exc()}")
        return None


def crawl_product_list(keyword):
    """Crawl product list for a keyword"""
    all_products = []
    
    write_log(f"START keyword='{keyword}'")
    
    for page in range(1, MAX_PAGE + 1):
        write_log(f"[{keyword}] page={page}")
        
        products = fetch_product_list(keyword, page)
        
        if not products:
            write_log(f"[{keyword}] No products found on page {page}, stopping")
            break
        
        if len(products) == 0:
            write_log(f"[{keyword}] Empty products list on page {page}, stopping")
            break
        
        all_products.extend(products)
        write_log(f"[{keyword}] page={page}, items={len(products)}")
        
        # Check for next page
        time.sleep(PAGE_DELAY)
    
    # Save to S3
    if all_products:
        keyword_safe = keyword.replace(' ', '_').replace('/', '_').replace("'", "_")
        key = f"{BASE_PREFIX}/product_list/{keyword_safe}/{today()}.json"
        s3_put_json(key, all_products)
        write_log(f"FINISH keyword='{keyword}' | items={len(all_products)} | s3=s3://{S3_BUCKET}/{key}")
    else:
        write_log(f"WARNING keyword='{keyword}' | No products found at all")
    
    return [p['id'] for p in all_products if p.get('id')]


# =========================
# LAMBDA HANDLER
# =========================

def lambda_handler(event, context):
    """Lambda handler - imports part 2 for product detail crawling"""
    # Import part 2 functions
    from amazon_crawl_lambda_2 import crawl_product_detail
    
    conn = get_db_connection()
    keywords = get_keywords_to_crawl(conn)

    write_log(f"START crawl | total_keywords={len(keywords)}")

    total_products = 0

    for keyword_id, keyword, last_crawled_at in keywords:
        try:
            write_log(
                f"START keyword_id={keyword_id} | "
                f"keyword='{keyword}' | last_crawled_at_before={last_crawled_at}"
            )

            # Update crawled_at immediately when starting
            update_keyword_crawled_at(conn, keyword_id)

            product_ids = crawl_product_list(keyword)
            
            write_log(f"DEBUG keyword_id={keyword_id} | Found {len(product_ids)} product IDs")

            for pid in product_ids:
                try:
                    if crawl_product_detail(pid):
                        total_products += 1
                except Exception as e:
                    write_log(f"ERROR product_id={pid} | {str(e)}")
                    import traceback
                    write_log(f"ERROR traceback: {traceback.format_exc()}")

            write_log(
                f"FINISH keyword_id={keyword_id} | "
                f"products={len(product_ids)} | crawled={total_products}"
            )

        except Exception as e:
            write_log(
                f"ERROR keyword_id={keyword_id} | "
                f"keyword='{keyword}' | error={str(e)}"
            )
            import traceback
            write_log(f"ERROR traceback: {traceback.format_exc()}")

    conn.close()
    write_log("FINISH crawl ALL")

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "total_keywords": len(keywords),
                "total_products": total_products
            },
            ensure_ascii=False
        ),
    }
