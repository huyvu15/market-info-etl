def extract_review_percentages(soup):
    """Extract review rating percentages"""
    ratings_data = soup.find_all('a', {'class': '_cr-ratings-histogram_style_histogram-row-container__Vh7Di'})
    rating_percentages = {}
    for rating in ratings_data:
        label = rating.get('aria-label')
        if label:
            try:
                if "5 stars" in label:
                    rating_percentages['5-star'] = label.split(' ')[0]
                elif "4 stars" in label:
                    rating_percentages['4-star'] = label.split(' ')[0]
                elif "3 stars" in label:
                    rating_percentages['3-star'] = label.split(' ')[0]
                elif "2 stars" in label:
                    rating_percentages['2-star'] = label.split(' ')[0]
                elif "1 star" in label:
                    rating_percentages['1-star'] = label.split(' ')[0]
            except IndexError:
                write_log(f"ERROR Error extracting data for label: {label}")
    return rating_percentages


def extract_shipping_info(soup):
    """Extract shipping and pricing information"""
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
    """Extract product description/bullet points"""
    feature_bullets = soup.find('ul', class_='a-unordered-list a-vertical a-spacing-mini')
    if feature_bullets:
        items = feature_bullets.find_all('li', class_='a-spacing-mini')
        return [clean_text(item.get_text()) for item in items if item]
    return "Không tìm thấy phần mô tả sản phẩm."


def extract_store_name(soup):
    """Extract store/seller name"""
    divsshop = soup.find('a', class_='a-link-normal', id='bylineInfo')
    if divsshop:
        return divsshop.get_text().replace("Visit the ", "")
    return "None"


def detailproduct_bucket(soup, divs2I):
    """Extract product details from bucket format (detailBulletsWrapper_feature_div)"""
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
    """Extract product details from table format (prodDetails)"""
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


def crawl_product_details(product_id):
    """Crawl detailed product information from Amazon product page"""
    url = f"https://www.amazon.com/dp/{product_id}"
    
    try:
        write_log(f"DEBUG Fetching product detail for: {product_id}")
        response = make_request(url)
        
        if not response:
            write_log(f"ERROR product_id={product_id} | Failed to get response")
            return None
        
        # Check for CAPTCHA
        if "Enter the characters you see below" in response.text or "Type the characters you see in this image" in response.text:
            write_log(f"ERROR product_id={product_id} | CAPTCHA detected")
            return None
        
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # Extract basic product info
        product_detail = {
            'id': product_id,
            'asin': product_id
        }
        
        # Extract product name
        title_elem = soup.find('span', id='productTitle')
        if title_elem:
            product_detail['name'] = clean_text(title_elem.get_text())
        
        # Extract price
        price_elem = soup.find('span', class_='a-offscreen')
        if price_elem:
            product_detail['price'] = clean_text(price_elem.get_text())
        else:
            # Try alternative price selectors
            price_elem = soup.find('span', class_='a-price-whole')
            if price_elem:
                product_detail['price'] = clean_text(price_elem.get_text())
        
        # Extract rating
        rating_elem = soup.find('span', class_='a-icon-alt')
        if rating_elem:
            rating_text = rating_elem.get_text()
            product_detail['rating_average'] = rating_text.split()[0] if rating_text else None
        
        # Extract review count
        review_elem = soup.find('span', id='acrCustomerReviewText')
        if review_elem:
            review_text = review_elem.get_text()
            # Extract number from text like "1,234 ratings"
            numbers = re.findall(r'\d+', review_text.replace(',', ''))
            product_detail['review_count'] = int(numbers[0]) if numbers else None
        
        # Extract product details (table or bucket format)
        divs2 = soup.find('div', id='prodDetails')
        divs2I = soup.find('div', id='detailBulletsWrapper_feature_div')
        
        if divs2:
            # Table format
            details = detailproduct_table(soup, divs2)
            product_detail.update(details)
        elif divs2I:
            # Bucket format
            details = detailproduct_bucket(soup, divs2I)
            product_detail.update(details)
        else:
            write_log(f"WARNING product_id={product_id} | Could not find product details section")
        
        # Extract description if not already extracted
        if 'Description' not in product_detail or not product_detail['Description']:
            desc = extract_description(soup)
            product_detail['Description'] = desc
        
        return product_detail
    
    except Exception as e:
        write_log(f"ERROR product_id={product_id} | {str(e)}")
        import traceback
        write_log(f"ERROR traceback: {traceback.format_exc()}")
        return None


def crawl_product_detail(product_id):
    """Crawl product detail and save to S3"""
    detail = crawl_product_details(product_id)
    
    if detail:
        key = f"{BASE_PREFIX}/product_detail/{product_id}/{today()}.json"
        s3_put_json(key, detail)
        write_log(f"SUCCESS product_id={product_id} | Saved to s3://{S3_BUCKET}/{key}")
        sleep()
        return True
    else:
        write_log(f"ERROR product_id={product_id} | Failed to fetch product detail")
        return False

# =========================
# LAMBDA HANDLER
# =========================

def lambda_handler(event, context):
    """Lambda handler - main entry point"""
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

