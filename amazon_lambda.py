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

S3_BUCKET = ""
BASE_PREFIX = "amazon/json"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/137.0.0.0 Safari/537.36 Edg/137.0.0.0"
)

HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
    "Accept-Encoding": "gzip, deflate, br, zstd",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-User": "?1",
    "Sec-Fetch-Dest": "document",
    "Sec-CH-UA": '"Microsoft Edge";v="137", "Chromium";v="137", "Not/A)Brand";v="24"',
    "Sec-CH-UA-Mobile": "?0",
    "Sec-CH-UA-Platform": '"Windows"',
}

TIMEOUT = 30
MAX_PAGE = 3
SLEEP_RANGE = (2, 4)
MAX_RETRIES = 2

s3 = boto3.client("s3")

def today():
    return datetime.utcnow().strftime("%Y-%m-%d")


def s3_put_json(key, data):
    try:
        s3.put_object(
            Bucket=S3_BUCKET,
            Key=key,
            Body=json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8"),
            ContentType="application/json"
        )
        return True
    except Exception as e:
        write_log(f"ERROR S3 put failed: {str(e)}")
        return False


def sleep():
    delay = random.uniform(*SLEEP_RANGE)
    time.sleep(delay)


def write_log(message: str):
    """Write log to S3 and CloudWatch"""
    date = today()
    key = f"amazon/log/{date}.txt"
    
    # Always print to CloudWatch logs first
    print(f"[{datetime.utcnow().isoformat()}] {message}")

    try:
        try:
            old = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read().decode()
        except:
            old = ""

        new = old + f"[{datetime.utcnow().isoformat()}] {message}\n"

        s3.put_object(
            Bucket=S3_BUCKET,
            Key=key,
            Body=new.encode(),
            ContentType="text/plain"
        )
    except Exception as e:
        print(f"ERROR writing log to S3: {str(e)}")


def clean_text(text):
    if not text:
        return None
    cleaned = re.sub(r'[\u200e\u200b\u200c\u200d\ufeff]', '', str(text).strip())
    return cleaned if cleaned else None


def extract_asin(url):
    """Extract ASIN from Amazon product URL"""
    if not url:
        return None
    patterns = [
        r'/dp/([A-Z0-9]{10})',
        r'/gp/product/([A-Z0-9]{10})',
        r'product/([A-Z0-9]{10})',
    ]
    for pattern in patterns:
        match = re.search(pattern, url)
        if match:
            return match.group(1)
    return None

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
        LIMIT 3
    """
    write_log(f"SQL query executed")

    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()

    write_log(f"Fetched {len(rows)} keywords")
    for r in rows:
        write_log(f"  - ID={r[0]} | keyword='{r[1]}' | last_crawled={r[2]}")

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
    write_log(f"Updated last_crawled_at for keyword_id={keyword_id}")

# =========================
# AMAZON CRAWLING
# =========================

def build_search_url(keyword, page=1):
    """Build Amazon search URL from keyword"""
    encoded_keyword = keyword.replace(' ', '+').replace('&', '%26')
    if page == 1:
        return f"https://www.amazon.com/s?k={encoded_keyword}"
    else:
        return f"https://www.amazon.com/s?k={encoded_keyword}&page={page}"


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

    headers = HEADERS.copy()
    headers["Referer"] = referer_url
    headers["Viewport-Width"] = viewport_width
    headers["Sec-CH-Viewport-Width"] = viewport_width
    headers["DPR"] = dpr
    headers["Device-Memory"] = device_memory
    headers["Downlink"] = downlink
    headers["ECT"] = ect
    headers["RTT"] = rtt
    headers["Cookie"] = "session-id=139-1850843-1586416; i18n-prefs=USD; ubid-main=134-8982362-6327259;"
    headers["Cache-Control"] = "max-age=0"
    headers["Pragma"] = "no-cache"
    
    return headers


def make_request(url, search_keyword=None, retry_count=0, session=None):
    """Make request with retry mechanism"""
    if retry_count >= MAX_RETRIES:
        write_log(f"ERROR: Max retries ({MAX_RETRIES}) reached for {url[:100]}")
        return None

    # Create new session if not provided (for Lambda reuse)
    if session is None:
        session = requests.Session()
        # Clear any existing cookies to avoid state issues
        session.cookies.clear()
        write_log(f"DEBUG: Created new session for request")

    try:
        write_log(f"DEBUG: Making request (attempt {retry_count + 1}/{MAX_RETRIES + 1}) to {url[:80]}...")
        sleep()
        
        headers = get_headers(search_keyword)
        write_log(f"DEBUG: Using headers with User-Agent: {headers.get('User-Agent', 'N/A')[:50]}...")
        
        response = session.get(url, headers=headers, timeout=TIMEOUT)
        
        write_log(f"DEBUG: Response status code: {response.status_code}")
        
        if response.status_code == 200:
            # Check for CAPTCHA before returning
            if "Enter the characters you see below" in response.text or "Type the characters you see in this image" in response.text:
                write_log(f"ERROR: CAPTCHA detected in response")
                return None
            if "Sorry, we just need to make sure you're not a robot" in response.text:
                write_log(f"ERROR: Robot check detected in response")
                return None
            write_log(f"DEBUG: Successfully got response (200 OK)")
            return response
        elif response.status_code == 503:
            write_log(f"WARNING: 503 Service Unavailable, retry {retry_count + 1}/{MAX_RETRIES}")
            time.sleep(random.uniform(5, 8))
            return make_request(url, search_keyword, retry_count + 1, session)
        elif response.status_code == 403:
            write_log(f"ERROR: 403 Forbidden - likely blocked by Amazon")
            return None
        elif response.status_code == 429:
            write_log(f"ERROR: 429 Too Many Requests - rate limited")
            return None
        else:
            write_log(f"ERROR: Unexpected status code {response.status_code}")
            return None

    except requests.exceptions.Timeout:
        write_log(f"ERROR: Request timeout after {TIMEOUT}s")
        if retry_count < MAX_RETRIES:
            time.sleep(random.uniform(3, 5))
            return make_request(url, search_keyword, retry_count + 1, session)
        return None
    except requests.exceptions.ConnectionError as e:
        write_log(f"ERROR: Connection error - {str(e)}")
        if retry_count < MAX_RETRIES:
            time.sleep(random.uniform(3, 5))
            return make_request(url, search_keyword, retry_count + 1, session)
        return None
    except Exception as e:
        write_log(f"ERROR: Request exception - {type(e).__name__}: {str(e)}")
        if retry_count < MAX_RETRIES:
            time.sleep(random.uniform(3, 5))
            return make_request(url, search_keyword, retry_count + 1, session)
        return None


# =========================
# HELPER FUNCTIONS
# =========================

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


def _get_calculate_shipping_days(item):
    """Helper to extract shipping days"""
    delivery = item.find('span', 'a-text-bold')
    return clean_text(delivery.get_text()) if delivery else None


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


def extract_product_from_item(item, search_keyword, soup=None):
    """Extract COMPLETE product data from a single search result item"""
    try:
        # Extract ASIN first (most reliable)
        asin = item.get('data-asin', '').strip() if hasattr(item, 'get') else None
        if not asin:
            # Try to extract from link
            link = _get_link(item)
            asin = extract_asin(link) if link else None
        
        if not asin or asin == '':
            return None
        
        product = {
            'asin': asin,
            'department': 'Search Result',
            'sub_department': search_keyword,
            'date_added': today()
        }
        
        # Product name - try multiple selectors (same as scraper)
        product['product_name'] = (
            _get_text(item, 'a', 'a-link-normal s-underline-text s-underline-link-text s-link-style a-text-normal') or
            _get_text(item, 'h2', 'a-size-base-plus a-spacing-none a-color-base a-text-normal') or
            _get_text(item, 'h2', 'a-size-mini a-spacing-none a-color-base s-line-clamp-2') or
            _get_text(item, 'h2', 'a-size-mini a-spacing-none a-color-base s-line-clamp-4')
        )
        
        # Price (price_x from search page)
        product['price_x'] = _get_text(item, 'span', 'a-offscreen')
        product['price'] = product['price_x']  # Also store as 'price' for compatibility
        
        # Rating
        product['rating'] = _get_rating(item)
        
        # Review count
        product['review'] = _get_text(item, 'span', 'a-size-base s-underline-text')
        
        # Link
        product['link'] = _get_link(item)
        
        # Image URL (soup is optional, only needed for extract_image_link)
        if soup:
            product['image_url'] = extract_image_link(soup, item)
        else:
            img_elem = item.find('img', class_='s-image')
            product['image_url'] = img_elem.get('src') if img_elem and img_elem.get('src') else None
        
        # Coupon discount (soup is optional, only needed for extract_coupon)
        if soup:
            product['coupon_discount'] = extract_coupon(soup, item)
        else:
            coupon_elem = item.find('span', class_='s-coupon-unclipped')
            if coupon_elem:
                coupon_text = coupon_elem.get_text(strip=True)
                if '%' in coupon_text:
                    product['coupon_discount'] = coupon_text.split()[1]
                elif '$' in coupon_text:
                    product['coupon_discount'] = coupon_text.split()[1]
                else:
                    product['coupon_discount'] = '0'
            else:
                product['coupon_discount'] = '0'
        
        # Delivery info
        product['day_delivered'] = _get_calculate_shipping_days(item)
        
        # Only return if we have minimum required fields
        if product.get('product_name') and product.get('asin'):
            return product
        
        return None
        
    except Exception as e:
        write_log(f"ERROR extracting product: {str(e)}")
        return None


def fetch_product_list(keyword, page, session=None):
    """Fetch product list from Amazon search results"""
    url = build_search_url(keyword, page)
    write_log(f"DEBUG: Fetching page {page} for keyword '{keyword}': {url[:100]}...")
    
    try:
        response = make_request(url, keyword, session=session)
        if not response:
            write_log(f"ERROR: No response for page {page} - keyword '{keyword}'")
            return []
        
        write_log(f"DEBUG: Got response status {response.status_code} for page {page}")
        
        # Check response content length
        content_length = len(response.text)
        write_log(f"DEBUG: Response content length: {content_length} bytes")
        
        # Check for CAPTCHA or blocking
        if "Enter the characters you see below" in response.text or "Type the characters you see in this image" in response.text:
            write_log(f"ERROR: CAPTCHA detected on page {page} for keyword '{keyword}'")
            return []
        
        if "Sorry, we just need to make sure you're not a robot" in response.text:
            write_log(f"ERROR: Robot check detected on page {page} for keyword '{keyword}'")
            return []
        
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # Detect layout (same as scraper)
        layout = detect_layout(soup)
        write_log(f"DEBUG: Detected layout type: {layout.get('type', 'unknown')}")
        
        # Use pre-found items if available (data-asin layout)
        if layout.get('items'):
            items = layout['items']
            start_idx = 0
        else:
            tag, class_name = layout['container']
            items = soup.find_all(tag, class_name)
            start_idx = 1 if layout['skip_first'] else 0
        
        write_log(f"DEBUG: Found {len(items)} items on page {page}, starting from index {start_idx}")
        
        if len(items) == 0:
            write_log(f"WARNING: No items found on page {page} - might be blocked or empty page")
            # Try to find any product-like elements
            test_items = soup.find_all('div', {'data-asin': True})
            write_log(f"DEBUG: Found {len(test_items)} elements with data-asin attribute")
        
        products = []
        for idx, item in enumerate(items[start_idx:], start=start_idx):
            try:
                product = extract_product_from_item(item, keyword, soup)
                if product:
                    products.append(product)
                    write_log(f"DEBUG: Extracted product {len(products)}: ASIN={product.get('asin', 'N/A')[:10]}")
                else:
                    write_log(f"DEBUG: Item {idx} did not yield valid product")
            except Exception as e:
                write_log(f"ERROR extracting product from item {idx}: {str(e)}")
                continue
        
        write_log(f"DEBUG: Extracted {len(products)} valid products from page {page} out of {len(items)} items")
        return products
    
    except Exception as e:
        write_log(f"ERROR in fetch_product_list for keyword '{keyword}' page {page}: {str(e)}")
        import traceback
        write_log(f"Traceback: {traceback.format_exc()}")
        return []


def extract_review_percentages(soup):
    """Extract rating percentages from product page (same as scraper)"""
    ratings_data = soup.find_all('a', {'class': '_cr-ratings-histogram_style_histogram-row-container__Vh7Di'})
    rating_percentages = {}
    for rating in ratings_data:
        label = rating.get('aria-label')
        if label:
            try:
                if "5 stars" in label:
                    rating_percentages['5-star'] = label.split()[0]
                elif "4 stars" in label:
                    rating_percentages['4-star'] = label.split()[0]
                elif "3 stars" in label:
                    rating_percentages['3-star'] = label.split()[0]
                elif "2 stars" in label:
                    rating_percentages['2-star'] = label.split()[0]
                elif "1 star" in label:
                    rating_percentages['1-star'] = label.split()[0]
            except IndexError:
                write_log(f"ERROR extracting data for label: {label}")
    return rating_percentages


def extract_shipping_info(soup):
    """Extract shipping and price information (same as scraper)"""
    price = priceamzship = eic = 'None'
    divider = soup.find_all('hr', class_='a-spacing-top-small a-divider-normal')
    if divider:
        for hr in divider:
            table = hr.find_next('table', class_='a-lineitem')
            if table:
                for row in table.find_all('tr'):
                    td_key = row.find('td', class_='a-span9 a-text-left')
                    td_value = row.find('td', class_='a-span2 a-text-right')
                    if td_key and td_value:
                        key_span = td_key.find('span', class_='a-size-base a-color-secondary')
                        value_span = td_value.find('span', class_='a-size-base a-color-base')
                        if key_span and value_span:
                            key_text = key_span.get_text(strip=True)
                            value_text = value_span.get_text(strip=True)
                            if 'Price' in key_text:
                                price = value_text
                            elif 'AmazonGlobal Shipping' in key_text:
                                priceamzship = value_text
                            elif 'Estimated Import Charges' in key_text:
                                eic = value_text
    return price, priceamzship, eic


def extract_description(soup):
    """Extract product description (same as scraper)"""
    feature_bullets = soup.find('ul', class_='a-unordered-list a-vertical a-spacing-mini')
    if feature_bullets:
        items = feature_bullets.find_all('li', class_='a-spacing-mini')
        return [item.get_text(strip=True) for item in items]
    return "Không tìm thấy phần mô tả sản phẩm."


def extract_store_name(soup):
    """Extract store name (same as scraper)"""
    divsshop = soup.find('a', class_='a-link-normal', id='bylineInfo')
    if divsshop:
        return divsshop.get_text().replace("Visit the ", "")
    return "None"


def detailproduct_bucket(soup, divs2I):
    """Extract product details from bucket format (same as scraper)"""
    description = extract_description(soup)
    rating_percentages = extract_review_percentages(soup)
    dimension = asinid = datefirstavailable = manufactures = country = sellerrank = color = modelnumber = weight = price = priceamzship = eic = shipping_days = 'None'

    divs3 = divs2I.find_all('span', class_='a-text-bold')
    for div in divs3:
        if 'Package Dimensions' in div.text.strip() or 'Dimensions' in div.text.strip():
            div4 = div.find_next_sibling('span')
            dimension = clean_text(div4.text.strip() if div4 else 'None')
        elif 'Item model number' in div.text.strip():
            div4 = div.find_next_sibling('span')
            modelnumber = clean_text(div4.text.strip() if div4 else 'None')
        elif 'Date First Available' in div.text.strip():
            div4 = div.find_next_sibling('span')
            datefirstavailable = clean_text(div4.text.strip() if div4 else 'None')
        elif 'Manufacturer' in div.text.strip():
            div4 = div.find_next_sibling('span')
            manufactures = clean_text(div4.text.strip() if div4 else 'None')
        elif 'ASIN' in div.text.strip():
            div4 = div.find_next_sibling('span')
            asinid = clean_text(div4.text.strip() if div4 else 'None')
        elif 'Country of Origin' in div.text.strip():
            div4 = div.find_next_sibling('span')
            country = clean_text(div4.text.strip() if div4 else 'None')
        elif 'Best Sellers Rank' in div.text.strip():
            parent_tag = div.parent
            sellerrank = clean_text(parent_tag.get_text(strip=True))
        elif 'Color' in div.text.strip():
            div4 = div.find_next_sibling('span')
            color = clean_text(div4.text.strip() if div4 else 'Not Given')

    price, priceamzship, eic = extract_shipping_info(soup)
    shop_name = extract_store_name(soup)
    
    return {
        "Dimension": dimension, "ASIN": asinid, "Date_First_Available": datefirstavailable,
        "Manufacturer": manufactures, "Store": shop_name, "Country_of_Origin": country,
        "Best_Sellers_Rank": sellerrank, "Color": color, "Item_Model_Number": modelnumber,
        "Item_Weight": weight, "Price": price, "Amazon_Global_Shipping": priceamzship,
        "Estimated_Import_Charges": eic, "Description": description,
        "5-star": rating_percentages.get('5-star', '0%'), "4-star": rating_percentages.get('4-star', '0%'),
        "3-star": rating_percentages.get('3-star', '0%'), "2-star": rating_percentages.get('2-star', '0%'),
        "1-star": rating_percentages.get('1-star', '0%')
    }


def detailproduct_table(soup, divs2):
    """Extract product details from table format (same as scraper)"""
    shop_name = extract_store_name(soup)
    description = extract_description(soup)
    rating_percentages = extract_review_percentages(soup)
    dimension = asinid = datefirstavailable = manufactures = country = sellerrank = color = modelnumber = weight = price = priceamzship = eic = shipping_days = 'None'

    divs3 = divs2.find_all('th', class_='a-color-secondary a-size-base prodDetSectionEntry')
    for div in divs3:
        if 'Manufacturer' in div.text.strip():
            divs7 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            manufactures = clean_text(divs7.text.strip() if divs7 else 'None')
        if 'Dimensions' in div.text.strip():
            divs4 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            dimension = clean_text(divs4.text.strip() if divs4 else 'None')
        if 'ASIN' in div.text.strip():
            divs5 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            asinid = clean_text(divs5.text.strip() if divs5 else 'None')
        if 'Date First Available' in div.text.strip():
            divs6 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            datefirstavailable = clean_text(divs6.text.strip() if divs6 else 'None')
        if 'Country of Origin' in div.text.strip():
            divs8 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            country = clean_text(divs8.text.strip() if divs8 else 'None')
        if 'Best Sellers Rank' in div.text.strip():
            divs9 = div.find_next_sibling('td')
            sellerrank = clean_text(divs9.text.strip() if divs9 else 'None')
        if 'Color' in div.text.strip():
            divs10 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            color = clean_text(divs10.text.strip() if divs10 else 'Not Given')
        if 'Item model number' in div.text.strip():
            divs11 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            modelnumber = clean_text(divs11.text.strip() if divs11 else 'Not Given')
        if 'Item Weight' in div.text.strip():
            divs12 = div.find_next_sibling('td', class_='a-size-base prodDetAttrValue')
            weight = clean_text(divs12.text.strip() if divs12 else 'Not Given')

    price, priceamzship, eic = extract_shipping_info(soup)
    
    return {
        "Dimension": dimension, "ASIN": asinid, "Date_First_Available": datefirstavailable,
        "Manufacturer": manufactures, "Store": shop_name, "Country_of_Origin": country,
        "Best_Sellers_Rank": sellerrank, "Color": color, "Item_Model_Number": modelnumber,
        "Item_Weight": weight, "Price": price, "Amazon_Global_Shipping": priceamzship,
        "Estimated_Import_Charges": eic, "Description": description,
        "5-star": rating_percentages.get('5-star', '0%'), "4-star": rating_percentages.get('4-star', '0%'),
        "3-star": rating_percentages.get('3-star', '0%'), "2-star": rating_percentages.get('2-star', '0%'),
        "1-star": rating_percentages.get('1-star', '0%')
    }


def fetch_product_detail(asin, session=None):
    """Fetch COMPLETE product detail from Amazon product page (same logic as scraper)"""
    url = f"https://www.amazon.com/dp/{asin}"
    write_log(f"Fetching detail for ASIN: {asin}")
    
    try:
        response = make_request(url, session=session)
        if not response:
            write_log(f"No response for ASIN {asin}")
            return None
        
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # Use same logic as scraper: detect layout and call appropriate function
        divs2 = soup.find('div', id='prodDetails')
        divs2I = soup.find('div', id='detailBulletsWrapper_feature_div')
        
        if divs2:
            # Table format
            detail_dict = detailproduct_table(soup, divs2)
        elif divs2I:
            # Bucket format
            detail_dict = detailproduct_bucket(soup, divs2I)
        else:
            write_log(f"WARNING: Could not find product details section for {asin}")
            return None
        
        # Convert to lowercase keys for consistency with lambda code
        detail = {
            'dimension': detail_dict.get('Dimension'),
            'date_first_available': detail_dict.get('Date_First_Available'),
            'manufacturer': detail_dict.get('Manufacturer'),
            'store': detail_dict.get('Store'),
            'country_of_origin': detail_dict.get('Country_of_Origin'),
            'best_sellers_rank': detail_dict.get('Best_Sellers_Rank'),
            'color': detail_dict.get('Color'),
            'item_model_number': detail_dict.get('Item_Model_Number'),
            'item_weight': detail_dict.get('Item_Weight'),
            'price_y': detail_dict.get('Price'),
            'amazon_global_shipping': detail_dict.get('Amazon_Global_Shipping'),
            'estimated_import_charges': detail_dict.get('Estimated_Import_Charges'),
            'description': detail_dict.get('Description'),
            'rating_5_star': detail_dict.get('5-star'),
            'rating_4_star': detail_dict.get('4-star'),
            'rating_3_star': detail_dict.get('3-star'),
            'rating_2_star': detail_dict.get('2-star'),
            'rating_1_star': detail_dict.get('1-star')
        }
        
        # Handle description - convert list to string if needed
        if isinstance(detail['description'], list):
            detail['description'] = ' | '.join(detail['description'][:10])
        elif detail['description'] == "Không tìm thấy phần mô tả sản phẩm.":
            detail['description'] = None
        
        write_log(f"Extracted product details for {asin}")
        return detail
    
    except Exception as e:
        write_log(f"ERROR in fetch_product_detail for {asin}: {str(e)}")
        import traceback
        write_log(f"Traceback: {traceback.format_exc()}")
        return None

# =========================
# PIPELINES
# =========================

def crawl_product_list(keyword, session=None):
    """Crawl product list for a keyword"""
    write_log(f"START crawl_product_list for keyword: '{keyword}'")
    all_products = []
    
    try:
        for page in range(1, MAX_PAGE + 1):
            write_log(f"[{keyword}] Starting to crawl page {page}/{MAX_PAGE}")
            
            try:
                products = fetch_product_list(keyword, page, session=session)
                write_log(f"[{keyword}] Page {page} returned {len(products) if products else 0} products")
            except Exception as e:
                write_log(f"ERROR in fetch_product_list for page {page}: {str(e)}")
                import traceback
                write_log(f"Traceback: {traceback.format_exc()}")
                products = []
            
            if not products or len(products) == 0:
                write_log(f"[{keyword}] No products on page {page}, stopping crawl")
                # Don't break immediately - might be temporary issue, try next page
                if page == 1:
                    write_log(f"[{keyword}] WARNING: No products on FIRST page - this is unusual")
                break
            
            all_products.extend(products)
            write_log(f"[{keyword}] Total products so far: {len(all_products)}")
            
            if page < MAX_PAGE:
                write_log(f"[{keyword}] Sleeping before next page...")
                sleep()
        
        write_log(f"[{keyword}] Finished crawling. Total products found: {len(all_products)}")
        
        # Save product list to S3 (even if empty, for debugging)
        keyword_safe = keyword.replace(' ', '_').replace('/', '_').replace('\\', '_').replace("'", "_")
        key = f"{BASE_PREFIX}/product_list/{keyword_safe}/{today()}.json"
        
        if all_products:
            write_log(f"[{keyword}] Attempting to save {len(all_products)} products to S3: {key}")
            if s3_put_json(key, all_products):
                write_log(f"✓ Saved {len(all_products)} products to S3: {key}")
            else:
                write_log(f"✗ Failed to save product list to S3")
        else:
            write_log(f"WARNING: No products to save for keyword '{keyword}'")
            # Save empty list for debugging
            debug_key = f"{BASE_PREFIX}/product_list/{keyword_safe}/DEBUG_{today()}.json"
            s3_put_json(debug_key, {"keyword": keyword, "products": [], "timestamp": datetime.utcnow().isoformat()})
            write_log(f"DEBUG: Saved empty result to {debug_key} for debugging")
        
        return all_products
    
    except Exception as e:
        write_log(f"FATAL ERROR in crawl_product_list for '{keyword}': {str(e)}")
        import traceback
        write_log(f"Traceback: {traceback.format_exc()}")
        return []


def crawl_and_merge_product(product, session=None):
    """Crawl product detail and merge with product info"""
    asin = product.get('asin')
    if not asin:
        write_log("ERROR: Product has no ASIN")
        return None, None
    
    detail = fetch_product_detail(asin, session=session)
    
    if detail and any(v is not None for v in detail.values()):
        # Merge P1 (search page) and P2 (detail page)
        complete = {
            # P1 fields
            'asin': product.get('asin'),
            'department': product.get('department'),
            'sub_department': product.get('sub_department'),
            'product_name': product.get('product_name'),
            'price_x': product.get('price_x'),
            'coupon_discount': product.get('coupon_discount'),
            'rating': product.get('rating'),
            'review': product.get('review'),
            'link': product.get('link'),
            'image_url': product.get('image_url'),
            'day_delivered': product.get('day_delivered'),
            'date_added': product.get('date_added'),
            # P2 fields
            'dimension': detail.get('dimension'),
            'date_first_available': detail.get('date_first_available'),
            'manufacturer': detail.get('manufacturer'),
            'store': detail.get('store'),
            'country_of_origin': detail.get('country_of_origin'),
            'best_sellers_rank': detail.get('best_sellers_rank'),
            'color': detail.get('color'),
            'item_model_number': detail.get('item_model_number'),
            'item_weight': detail.get('item_weight'),
            'amazon_global_shipping': detail.get('amazon_global_shipping'),
            'estimated_import_charges': detail.get('estimated_import_charges'),
            'description': detail.get('description'),
            'rating_5_star': detail.get('rating_5_star'),
            'rating_4_star': detail.get('rating_4_star'),
            'rating_3_star': detail.get('rating_3_star'),
            'rating_2_star': detail.get('rating_2_star'),
            'rating_1_star': detail.get('rating_1_star'),
            'price_y': detail.get('price_y')
        }
        
        # Save to complete folder
        key = f"{BASE_PREFIX}/product_complete/{asin}/{today()}.json"
        if s3_put_json(key, complete):
            name_preview = product.get('product_name', 'N/A')[:50]
            write_log(f"✓ Complete: {asin} - {name_preview}")
            return complete, None
        else:
            write_log(f"✗ Failed to save complete product")
            return None, product
    else:
        # Save to incomplete folder (only P1)
        key = f"{BASE_PREFIX}/product_incomplete/{asin}/{today()}.json"
        if s3_put_json(key, product):
            name_preview = product.get('product_name', 'N/A')[:50]
            write_log(f"⚠ Incomplete: {asin} - {name_preview}")
            return None, product
        else:
            write_log(f"✗ Failed to save incomplete product")
            return None, None

# =========================
# LAMBDA HANDLER
# =========================

def lambda_handler(event, context):
    """Lambda handler with proper resource cleanup"""
    start_time = time.time()
    conn = None
    session = None
    
    try:
        # Create fresh session for this invocation to avoid state issues
        session = requests.Session()
        session.cookies.clear()  # Clear any cookies from previous invocations
        
        write_log("="*50)
        write_log("START AMAZON CRAWL")
        write_log("="*50)
        
        # Get database connection
        write_log("DEBUG: Getting database connection...")
        try:
            conn = get_db_connection()
            write_log("DEBUG: Database connection established successfully")
        except Exception as e:
            write_log(f"FATAL: Failed to connect to database: {str(e)}")
            import traceback
            write_log(f"Traceback: {traceback.format_exc()}")
            raise
        
        write_log("DEBUG: Fetching keywords from database...")
        try:
            keywords = get_keywords_to_crawl(conn)
            write_log(f"DEBUG: Retrieved {len(keywords)} keywords from database")
        except Exception as e:
            write_log(f"FATAL: Failed to fetch keywords: {str(e)}")
            import traceback
            write_log(f"Traceback: {traceback.format_exc()}")
            raise

        write_log(f"Found {len(keywords)} keywords to crawl")
        
        if len(keywords) == 0:
            write_log("WARNING: No keywords to crawl, returning early")
            return {
                "statusCode": 200,
                "body": json.dumps({
                    "total_keywords": 0,
                    "total_products": 0,
                    "complete_products": 0,
                    "incomplete_products": 0,
                    "message": "No keywords to crawl"
                }, ensure_ascii=False, indent=2)
            }

        stats = {
            'total_keywords': len(keywords),
            'total_products': 0,
            'complete_products': 0,
            'incomplete_products': 0
        }

        for keyword_id, keyword, last_crawled_at in keywords:
            try:
                write_log(f"\n{'─'*50}")
                write_log(f"KEYWORD: '{keyword}' (ID={keyword_id})")
                write_log(f"Last crawled: {last_crawled_at}")
                write_log(f"{'─'*50}")

                # Crawl product list (P1) - pass session to maintain cookies within invocation
                # DON'T update timestamp yet - only update after successful crawl
                write_log(f"DEBUG: Starting crawl_product_list for keyword '{keyword}'")
                try:
                    products = crawl_product_list(keyword, session=session)
                    write_log(f"DEBUG: crawl_product_list returned: type={type(products)}, length={len(products) if products else 'N/A'}")
                except Exception as e:
                    write_log(f"FATAL ERROR in crawl_product_list for '{keyword}': {str(e)}")
                    import traceback
                    write_log(f"Traceback: {traceback.format_exc()}")
                    products = None
                
                if products is None:
                    write_log(f"ERROR: crawl_product_list returned None for '{keyword}'")
                    continue
                
                write_log(f"Found {len(products)} products for '{keyword}'")

                # Only update timestamp if we got products (even if 0, as long as crawl completed)
                if products is not None:  # products can be empty list, that's OK
                    # Update timestamp after successful crawl attempt
                    update_keyword_crawled_at(conn, keyword_id)
                    write_log(f"Updated last_crawled_at for keyword_id={keyword_id}")
                else:
                    write_log(f"WARNING: crawl_product_list returned None for '{keyword}', not updating timestamp")

                # Crawl details for each product (P2)
                if products and len(products) > 0:
                    for i, product in enumerate(products, 1):
                        try:
                            write_log(f"Processing product {i}/{len(products)}")
                            complete, incomplete = crawl_and_merge_product(product, session=session)
                            
                            stats['total_products'] += 1
                            if complete:
                                stats['complete_products'] += 1
                            else:
                                stats['incomplete_products'] += 1
                            
                            # Sleep between products to avoid rate limiting
                            if i < len(products):
                                sleep()
                        
                        except Exception as e:
                            write_log(f"ERROR processing product {i}: {str(e)}")
                            import traceback
                            write_log(f"Traceback: {traceback.format_exc()}")
                            stats['incomplete_products'] += 1
                            continue
                else:
                    write_log(f"WARNING: No products to process for keyword '{keyword}'")
                
                write_log(f"✓ Completed keyword '{keyword}': {len(products) if products else 0} products")
            
            except Exception as e:
                write_log(f"ERROR processing keyword '{keyword}': {str(e)}")
                import traceback
                write_log(f"Traceback: {traceback.format_exc()}")
                continue
        
        elapsed_time = time.time() - start_time
        write_log("="*50)
        write_log("FINISH AMAZON CRAWL")
        write_log(f"Total time: {elapsed_time:.2f} seconds")
        write_log(f"Keywords: {stats['total_keywords']}")
        write_log(f"Total products: {stats['total_products']}")
        write_log(f"Complete: {stats['complete_products']}")
        write_log(f"Incomplete: {stats['incomplete_products']}")
        write_log("="*50)
        
        return {
            "statusCode": 200,
            "body": json.dumps(stats, ensure_ascii=False, indent=2)
        }
    
    except Exception as e:
        write_log(f"FATAL ERROR in lambda_handler: {str(e)}")
        import traceback
        write_log(f"Traceback: {traceback.format_exc()}")
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)}, ensure_ascii=False)
        }
    
    finally:
        # Always cleanup resources
        if conn:
            try:
                conn.close()
                write_log("Database connection closed")
            except Exception as e:
                write_log(f"ERROR closing database connection: {str(e)}")
        
        if session:
            try:
                session.close()
                write_log("HTTP session closed")
            except Exception as e:
                write_log(f"ERROR closing session: {str(e)}")