#!/usr/bin/env python3
"""
Florida Business → Shopify Store Discovery Pipeline

1. Reads Florida SOS business data (fixed-width text files)
2. Derives domains from business names (guessing + DuckDuckGo fallback)
3. Checks which are Shopify stores
4. Qualifies them with revenue scoring
5. Outputs a CSV ready for Apollo enrichment

Usage:
    python3 florida_pipeline.py --trial                    # Small trial (50 businesses)
    python3 florida_pipeline.py --year 2024 --workers 15   # Full year 2024 (downloads + processes)
    python3 florida_pipeline.py --month 202403 --workers 15 # Specific month (downloads if needed)
    python3 florida_pipeline.py --download-days 5          # Latest 5 days only
"""

import sys
import os
import csv
import json
import re
import time
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import unquote, urlparse

# Force UTF-8 stdout/stderr so Unicode business names don't crash print() on Windows
try:
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')
except Exception:
    pass

import requests
import urllib3
urllib3.disable_warnings()
from curl_cffi import requests as cf

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
}

SESSION = requests.Session()
SESSION.headers.update(HEADERS)
SESSION.verify = False

PROFILES = ['chrome', 'chrome110', 'chrome116']
SKIP_DOMAINS = [
    'facebook.com', 'yelp.com', 'linkedin.com', 'instagram.com',
    'twitter.com', 'x.com', 'yellowpages.com', 'bbb.org', 'mapquest.com',
    'sunbiz.org', 'opencorporates', 'bizapedia', 'dnb.com',
    'google.com', 'apple.com', 'amazon.com', 'wikipedia.org',
    'bloomberg.com', 'crunchbase.com', 'manta.com', 'chamberofcommerce',
    'zoominfo.com', 'buzzfile.com', 'youtube.com', 'tiktok.com',
    'pinterest.com', 'reddit.com', 'nextdoor.com',
]

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "florida_data")
os.makedirs(DATA_DIR, exist_ok=True)

ECOM_KEYWORDS = [
    'shop', 'store', 'boutique', 'goods', 'apparel', 'clothing', 'wear',
    'fashion', 'jewelry', 'jewellery', 'accessories', 'handbag', 'bag',
    'shoe', 'sneaker', 'beauty', 'skincare', 'cosmetic', 'makeup', 'salon',
    'hair', 'nail', 'lash', 'spa', 'wellness', 'supplement', 'vitamin',
    'outdoor', 'sport', 'surf', 'swim', 'yoga', 'fitness', 'gym',
    'supply', 'supplies', 'market', 'brand', 'craft', 'artisan', 'handmade',
    'candle', 'soap', 'bath', 'home decor', 'furniture', 'gift', 'toy',
    'pet', 'paw', 'coffee', 'tea', 'food', 'bakery', 'kitchen', 'gourmet',
    'design', 'collection', 'trunk', 'closet', 'wardrobe', 'threads',
    'prints', 'embroidery', 'tshirt', 'tee ', 'merch',
]


def is_ecom_business(name):
    """Return True if business name suggests e-commerce."""
    name_lower = name.lower()
    return any(kw in name_lower for kw in ECOM_KEYWORDS)


# ═══════════════════════════════════════════════════════════
# STEP 1: Download Florida SOS Data
# ═══════════════════════════════════════════════════════════

def get_available_files():
    """List available daily files from Florida SFTP via WebDAV (curl_cffi to bypass Cloudflare)."""
    r = cf.request('PROPFIND', 'https://sftp.floridados.gov/Public/doc/cor/',
        impersonate='chrome', auth=('Public', 'PubAccess1845!'),
        timeout=30, headers={'Depth': '1'})

    import xml.etree.ElementTree as ET
    ns = {'D': 'DAV:'}
    root = ET.fromstring(r.text)

    files = []
    for resp in root.findall('.//D:response', ns):
        href = resp.find('D:href', ns).text
        size = resp.find('.//D:getcontentlength', ns)
        s = int(size.text) if size is not None and size.text.isdigit() else 0
        if href.endswith('.txt'):
            files.append((href, s))
    files.sort(reverse=True)
    return files


def download_daily_files(num_days=5):
    """Download the most recent daily files."""
    print(f"  Fetching file list from Florida SOS...")
    files = get_available_files()
    print(f"  Found {len(files)} total files")

    downloaded = []
    for href, size in files[:num_days]:
        fname = href.split('/')[-1]
        local_path = os.path.join(DATA_DIR, fname)

        if os.path.exists(local_path):
            print(f"  Already have: {fname}")
            downloaded.append(local_path)
            continue

        print(f"  Downloading: {fname} ({size//1024}KB)...")
        r = cf.get(f'https://sftp.floridados.gov{href}',
            impersonate='chrome', auth=('Public', 'PubAccess1845!'), timeout=60)
        if r.status_code == 200:
            with open(local_path, 'wb') as f:
                f.write(r.content)
            downloaded.append(local_path)

    return downloaded


def download_year(year):
    """Download all daily files for a given year."""
    print(f"  Fetching file list from Florida SOS...")
    all_files = get_available_files()

    year_files = [(h, s) for h, s in all_files if f'/{year}' in h]
    year_files.sort()
    print(f"  Found {len(year_files)} files for {year}")

    downloaded = []
    for i, (href, size) in enumerate(year_files, 1):
        fname = href.split('/')[-1]
        local_path = os.path.join(DATA_DIR, fname)

        if os.path.exists(local_path):
            downloaded.append(local_path)
            continue

        print(f"  [{i}/{len(year_files)}] Downloading: {fname} ({size//1024}KB)...")
        try:
            r = cf.get(f'https://sftp.floridados.gov{href}',
                impersonate='chrome', auth=('Public', 'PubAccess1845!'), timeout=120)
            if r.status_code == 200:
                with open(local_path, 'wb') as f:
                    f.write(r.content)
                downloaded.append(local_path)
        except Exception as e:
            print(f"         Failed: {e}")

    print(f"  Downloaded: {len(downloaded)} files")
    return downloaded


# ═══════════════════════════════════════════════════════════
# STEP 2: Parse Florida Fixed-Width Data
# ═══════════════════════════════════════════════════════════

def parse_florida_file(filepath):
    """Parse a Florida SOS fixed-width corporate data file."""
    businesses = []
    with open(filepath, 'r', encoding='latin-1') as f:
        for line in f:
            if len(line) < 335:
                continue
            if line[204:205] != 'A':  # Only active businesses
                continue

            businesses.append({
                "corp_number": line[0:12].strip(),
                "name": line[12:204].strip(),
                "filing_type": line[205:220].strip(),
                "addr1": line[220:260].strip(),
                "addr2": line[260:300].strip(),
                "city": line[300:328].strip(),
                "state": line[328:330].strip(),
                "zip": line[330:335].strip(),
            })
    return businesses


# ═══════════════════════════════════════════════════════════
# STEP 3: Domain Discovery
# ═══════════════════════════════════════════════════════════

def clean_name_to_domain(name):
    """Derive likely domain from business name."""
    original = name
    # Remove common business suffixes
    for suffix in [' LLC', ' L.L.C.', ' INC.', ' INC', ' CORP.', ' CORP',
                   ' CO.', ' CO', ' LTD.', ' LTD', ' LP', ' PLLC', ' PA',
                   ' PC', ' DBA', ' GROUP', ' HOLDINGS', ' ENTERPRISES',
                   ' INTERNATIONAL', ' SOLUTIONS', ' SERVICES', ' COMPANY']:
        name = name.replace(suffix, '')

    name = name.strip().lower()
    name = re.sub(r'[^a-z0-9\s]', '', name)
    name = name.strip()

    if not name or len(name) < 3:
        return []

    # Generate candidate domains
    no_spaces = re.sub(r'\s+', '', name)
    hyphenated = re.sub(r'\s+', '-', name)

    candidates = [
        no_spaces + '.com',
        hyphenated + '.com',
        no_spaces + '.co',
        no_spaces + '.shop',
        'shop' + no_spaces + '.com',
        'the' + no_spaces + '.com',
    ]
    return candidates


def check_domain_exists(domain, timeout=4):
    """Quick check if domain resolves to a website."""
    try:
        r = cf.get(f'https://{domain}', impersonate='chrome', timeout=timeout, allow_redirects=True)
        return r.status_code < 500, r.url
    except:
        pass
    try:
        r = cf.get(f'http://{domain}', impersonate='chrome', timeout=timeout, allow_redirects=True)
        return r.status_code < 500, r.url
    except:
        pass
    return False, ""


def ddg_find_domain(business_name, city, state="FL", timeout=10, idx=0):
    """Use DuckDuckGo to find business website (curl_cffi Chrome impersonation)."""
    clean_name = re.sub(
        r'\b(LLC|L\.L\.C\.|INC|CORP|CO|LTD|LP|PLLC|PA|PC|DBA|GROUP|HOLDINGS|ENTERPRISES|INTERNATIONAL|SOLUTIONS|SERVICES|COMPANY)\b',
        '', business_name, flags=re.IGNORECASE
    ).strip(' .,')
    query = f'"{clean_name}" {city} {state} shop store'
    try:
        r = cf.get(
            'https://html.duckduckgo.com/html/',
            params={'q': query},
            impersonate=PROFILES[idx % len(PROFILES)],
            timeout=timeout,
        )
        if r.status_code != 200:
            return None
        redirects = re.findall(r'//duckduckgo\.com/l/\?uddg=([^&"]+)', r.text)
        for redir in redirects[:5]:
            domain = urlparse(unquote(redir)).netloc.replace('www.', '').lower()
            if domain and not any(s in domain for s in SKIP_DOMAINS):
                return domain
    except:
        pass
    return None


def find_domain(business):
    """Try to find domain: guess first, DDG fallback."""
    name = business["name"]
    city = business["city"]

    # Method 1: Domain guessing (instant)
    candidates = clean_name_to_domain(name)
    for domain in candidates[:3]:  # Only try top 3 guesses
        exists, final_url = check_domain_exists(domain)
        if exists:
            return domain, "guess", final_url

    # Method 2: DuckDuckGo (slower, use as fallback)
    ddg_domain = ddg_find_domain(name, city)
    if ddg_domain:
        return ddg_domain, "ddg", ""

    return None, "not_found", ""


# ═══════════════════════════════════════════════════════════
# STEP 4: Shopify Detection + Qualification
# ═══════════════════════════════════════════════════════════

def check_shopify_and_qualify(domain, timeout=8):
    """Check if domain is Shopify and score it."""
    url = f"https://{domain}"
    result = {"is_shopify": False, "score": 0, "tier": "SKIP", "signals": {}}

    try:
        r = cf.get(url, impersonate='chrome', timeout=timeout, allow_redirects=True)
        html = r.text.lower()
    except:
        return result

    # Shopify check — use specific indicators to avoid false positives
    shopify_indicators = ["cdn.shopify.com", "shopify-section"]
    if not any(ind in html for ind in shopify_indicators):
        return result

    result["is_shopify"] = True

    # Quick qualification
    score = 0

    # Products
    try:
        pr = cf.get(f"{url}/products.json?limit=250", impersonate='chrome', timeout=6)
        if pr.status_code == 200:
            products = pr.json().get("products", [])
            count = len(products)
            result["signals"]["products"] = count
            if count >= 100: score += 15
            elif count >= 50: score += 12
            elif count >= 20: score += 8
            elif count >= 10: score += 5
            elif count >= 5: score += 3

            # Avg price
            prices = []
            for p in products:
                for v in p.get("variants", []):
                    try:
                        price = float(v.get("price", 0))
                        if price > 0: prices.append(price)
                    except: pass
            if prices:
                avg = sum(prices) / len(prices)
                result["signals"]["avg_price"] = round(avg, 2)
                if avg >= 200: score += 12
                elif avg >= 100: score += 10
                elif avg >= 50: score += 7
                elif avg >= 25: score += 4

            # Multiple product types/vendors = established catalog
            vendors = set(p.get("vendor", "") for p in products if p.get("vendor"))
            if len(vendors) >= 5: score += 5
            elif len(vendors) >= 2: score += 2
            result["signals"]["vendors"] = len(vendors)
    except:
        pass

    # Pixels
    pixels = []
    if any(x in html for x in ["fbq(", "fbevents.js", "facebook.com/tr"]): pixels.append("Meta")
    if any(x in html for x in ["ttq.load", "analytics.tiktok"]): pixels.append("TikTok")
    if any(x in html for x in ["googleads.g.doubleclick", "gtag('event', 'conversion'"]): pixels.append("Google Ads")
    if any(x in html for x in ["pintrk("]): pixels.append("Pinterest")
    result["signals"]["pixels"] = pixels
    if len(pixels) >= 3: score += 15
    elif len(pixels) >= 2: score += 10
    elif len(pixels) >= 1: score += 5

    # Apps
    app_checks = {
        "Klaviyo": ["klaviyo"], "Gorgias": ["gorgias"], "Yotpo": ["yotpo"],
        "Judge.me": ["judge.me", "judgeme"], "Okendo": ["okendo"],
        "Rebuy": ["rebuy"], "Omnisend": ["omnisend"], "Attentive": ["attentive"],
        "ReCharge": ["rechargepayments", "rechargeapps"],
        "Afterpay": ["afterpay"], "Klarna": ["klarna"], "Sezzle": ["sezzle"],
        "Affirm": ["affirm"], "Privy": ["privy"], "Triple Whale": ["triplewhale"],
    }
    apps = [name for name, patterns in app_checks.items() if any(p in html for p in patterns)]
    result["signals"]["apps"] = apps
    if len(apps) >= 5: score += 20
    elif len(apps) >= 3: score += 15
    elif len(apps) >= 2: score += 10
    elif len(apps) >= 1: score += 6

    # High-value apps get bonus points (these signal real revenue)
    premium_apps = {"Klaviyo": 5, "Gorgias": 8, "Triple Whale": 10, "Rebuy": 8,
                    "Attentive": 6, "Okendo": 5, "ReCharge": 8}
    for app in apps:
        if app in premium_apps:
            score += premium_apps[app]

    # BNPL
    bnpl = [n for n in ["afterpay", "klarna", "sezzle", "affirm"] if n in html]
    if len(bnpl) >= 2: score += 8
    elif len(bnpl) >= 1: score += 4

    # GTM
    if "googletagmanager.com/gtm.js" in html: score += 3

    # Reviews
    review_matches = re.findall(r'(\d[\d,]*)\s*(?:reviews?|ratings?)', html)
    if review_matches:
        counts = [int(m.replace(",", "")) for m in review_matches]
        rc = max(counts)
        result["signals"]["reviews"] = rc
        if rc >= 500: score += 15
        elif rc >= 100: score += 10
        elif rc >= 20: score += 5

    # Hard disqualify: fewer than 5 products = not a real store
    products_count = result["signals"].get("products", 0)
    if products_count < 5:
        result["score"] = 0
        result["tier"] = "SKIP"
        return result

    result["score"] = score
    if score >= 40: result["tier"] = "HOT"
    elif score >= 25: result["tier"] = "WARM"
    elif score >= 12: result["tier"] = "COOL"
    else: result["tier"] = "COLD"

    return result


# ═══════════════════════════════════════════════════════════
# STEP 5: Full Pipeline
# ═══════════════════════════════════════════════════════════

def process_business(business, idx=0):
    """Full pipeline for one business: guess domain → check Shopify → DDG fallback."""
    name = business["name"]
    city = business["city"]

    result = {
        "business": business,
        "domain": None,
        "domain_method": "not_found",
        "shopify": None,
    }

    # Method 1: Domain guessing
    guessed_domain = None
    candidates = clean_name_to_domain(name)
    for domain in candidates[:3]:
        exists, final_url = check_domain_exists(domain)
        if exists:
            guessed_domain = domain
            shopify_result = check_shopify_and_qualify(domain)
            if shopify_result["is_shopify"]:
                result["domain"] = domain
                result["domain_method"] = "guess"
                result["shopify"] = shopify_result
                return result
            break  # domain exists but not Shopify — try DDG

    # Method 2: DDG fallback — runs when guess missed or wasn't Shopify
    ddg_domain = ddg_find_domain(name, city, idx=idx)
    if ddg_domain and ddg_domain != guessed_domain:
        shopify_result = check_shopify_and_qualify(ddg_domain)
        result["domain"] = ddg_domain
        result["domain_method"] = "ddg"
        result["shopify"] = shopify_result
        return result

    # Record guessed domain even if not Shopify
    if guessed_domain:
        result["domain"] = guessed_domain
        result["domain_method"] = "guess"

    return result


def main():
    parser = argparse.ArgumentParser(description="Florida Business → Shopify Discovery Pipeline")
    parser.add_argument("--trial", action="store_true", help="Trial run (50 businesses)")
    parser.add_argument("--limit", type=int, default=None, help="Max businesses to process")
    parser.add_argument("--download-days", type=int, default=5, help="Days of data to download")
    parser.add_argument("--year", default=None, help="Download and process entire year (e.g. 2024)")
    parser.add_argument("--month", default=None, help="Use local files for a specific month (e.g. 202403)")
    parser.add_argument("--workers", type=int, default=5, help="Parallel workers")
    parser.add_argument("--skip-ddg", action="store_true", help="Skip DuckDuckGo fallback (faster)")
    parser.add_argument("--output", default=None, help="Output CSV path")
    args = parser.parse_args()

    if args.trial:
        args.limit = 50
        args.download_days = 2

    # Step 1: Download data or use local files
    print(f"\n{'='*70}")
    print(f"  FLORIDA SHOPIFY DISCOVERY PIPELINE")
    print(f"{'='*70}\n")

    if args.year:
        print(f"  Step 1: Downloading all {args.year} data from Florida SOS...")
        dl_files = download_year(args.year)
        # Load all files for that year from local
        files = sorted([
            os.path.join(DATA_DIR, f) for f in os.listdir(DATA_DIR)
            if f.startswith(args.year) and f.endswith('.txt')
        ])
        print(f"  Loaded {len(files)} files for {args.year}")
    elif args.month:
        print(f"  Step 1: Loading local files for {args.month}...")
        # Download first if not present locally
        existing = [f for f in os.listdir(DATA_DIR) if f.startswith(args.month) and f.endswith('.txt')]
        if not existing:
            print(f"  No local files found, downloading {args.month}...")
            all_remote = get_available_files()
            month_files = [(h, s) for h, s in all_remote if f'/{args.month}' in h]
            month_files.sort()
            print(f"  Found {len(month_files)} files for {args.month}")
            for i, (href, size) in enumerate(month_files, 1):
                fname = href.split('/')[-1]
                local_path = os.path.join(DATA_DIR, fname)
                if os.path.exists(local_path):
                    continue
                print(f"  [{i}/{len(month_files)}] Downloading: {fname} ({size//1024}KB)...")
                try:
                    r = cf.get(f'https://sftp.floridados.gov{href}',
                        impersonate='chrome', auth=('Public', 'PubAccess1845!'), timeout=120)
                    if r.status_code == 200:
                        with open(local_path, 'wb') as f:
                            f.write(r.content)
                except:
                    pass
        files = sorted([
            os.path.join(DATA_DIR, f) for f in os.listdir(DATA_DIR)
            if f.startswith(args.month) and f.endswith('.txt')
        ])
        print(f"  Found {len(files)} files")
    else:
        print(f"  Step 1: Downloading Florida SOS data...")
        files = download_daily_files(args.download_days)

    # Step 2: Parse businesses
    print(f"\n  Step 2: Parsing business records...")
    all_businesses = []
    for fp in files:
        businesses = parse_florida_file(fp)
        all_businesses.extend(businesses)
    print(f"  Total active businesses: {len(all_businesses)}")

    # Filter to e-commerce relevant businesses only
    all_businesses = [b for b in all_businesses if is_ecom_business(b["name"])]
    print(f"  After e-commerce filter:  {len(all_businesses)}")

    if args.limit:
        all_businesses = all_businesses[:args.limit]

    # Resume capability: skip businesses already processed in a previous run.
    # We track by corp_number (unique 12-char ID from Florida SOS).
    processed_path = os.path.join(BASE_DIR, "processed_corp_numbers.txt")
    processed_set = set()
    if os.path.exists(processed_path):
        with open(processed_path, "r", encoding="utf-8") as pf:
            for line in pf:
                cn = line.strip()
                if cn:
                    processed_set.add(cn)
        print(f"  Resume: found {len(processed_set)} previously-processed businesses, will skip them")

    if processed_set:
        before = len(all_businesses)
        all_businesses = [b for b in all_businesses if b.get("corp_number") not in processed_set]
        skipped = before - len(all_businesses)
        print(f"  Resume: skipped {skipped}, {len(all_businesses)} remaining to process")

    print(f"  Processing: {len(all_businesses)}")

    # Step 3-4: Find domains + check Shopify + qualify
    print(f"\n  Step 3-4: Finding domains & checking Shopify...\n")

    results = []
    completed = 0
    domains_found = 0
    shopify_found = 0
    total = len(all_businesses)

    # Open CSV for incremental writes so progress survives crashes/restarts.
    # Append mode if file already exists (preserves prior runs' qualified leads).
    output_path = args.output or os.path.join(BASE_DIR, "florida_shopify_stores.csv")
    fieldnames = [
        "Corp Number", "Business Name", "City", "State", "Zip", "Domain",
        "Domain Method", "Score", "Tier", "Products", "Avg Price",
        "Ad Pixels", "Apps", "Reviews",
    ]
    csv_exists = os.path.exists(output_path) and os.path.getsize(output_path) > 0
    csv_file = open(output_path, "a" if csv_exists else "w", newline="", encoding="utf-8")
    csv_writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
    if not csv_exists:
        csv_writer.writeheader()
        csv_file.flush()

    # Open processed-corp-numbers log in append mode for incremental tracking
    processed_log = open(processed_path, "a", encoding="utf-8")

    all_shopify = []

    # Process sequentially to respect DDG rate limits
    # But domain guessing can be parallel
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = {executor.submit(process_business, b, i): b for i, b in enumerate(all_businesses)}

        for future in as_completed(futures):
            completed += 1
            try:
                result = future.result()
            except Exception as e:
                print(f"     [{completed}/{total}] worker error: {e}")
                continue
            results.append(result)

            biz = result["business"]
            domain = result["domain"]
            method = result["domain_method"]
            shopify = result["shopify"]

            if domain:
                domains_found += 1

            # Incrementally write qualified Shopify stores to CSV
            if shopify and shopify["is_shopify"]:
                all_shopify.append(result)
                if shopify["tier"] != "SKIP":
                    try:
                        sigs = shopify["signals"]
                        csv_writer.writerow({
                            "Corp Number": biz.get("corp_number", ""),
                            "Business Name": biz["name"],
                            "City": biz["city"],
                            "State": biz["state"],
                            "Zip": biz["zip"],
                            "Domain": domain,
                            "Domain Method": method,
                            "Score": shopify["score"],
                            "Tier": shopify["tier"],
                            "Products": sigs.get("products", ""),
                            "Avg Price": sigs.get("avg_price", ""),
                            "Ad Pixels": ", ".join(sigs.get("pixels", [])),
                            "Apps": ", ".join(sigs.get("apps", [])),
                            "Reviews": sigs.get("reviews", ""),
                        })
                        csv_file.flush()
                    except Exception as e:
                        print(f"     csv write error: {e}")

            # Record this corp_number as processed (for resume on next run)
            try:
                cn = biz.get("corp_number", "")
                if cn:
                    processed_log.write(cn + "\n")
                    processed_log.flush()
            except Exception:
                pass

            # Defensive print wrapper — never let a console encoding bug kill the run
            def safe_print(msg):
                try:
                    print(msg)
                except Exception:
                    try:
                        print(msg.encode("ascii", "replace").decode("ascii"))
                    except Exception:
                        pass

            if shopify and shopify["is_shopify"]:
                shopify_found += 1
                tier = shopify["tier"]
                score = shopify["score"]
                icon = {"HOT": ">>", "WARM": "> ", "COOL": "  ", "COLD": "  "}.get(tier, "  ")
                safe_print(f"  {icon} [{completed}/{total}] SHOPIFY {tier:<5} {score:>3}pts  {biz['name'][:35]:<35}  {domain}")
                if tier in ("HOT", "WARM"):
                    apps = shopify["signals"].get("apps", [])
                    if apps:
                        safe_print(f"         Apps: {', '.join(apps[:6])}")
            elif domain:
                safe_print(f"     [{completed}/{total}] domain found but not Shopify:  {biz['name'][:35]:<35}  {domain}")
            else:
                if completed % 10 == 0:
                    safe_print(f"     [{completed}/{total}] scanning... ({domains_found} domains, {shopify_found} Shopify so far)")

    csv_file.close()
    try:
        processed_log.close()
    except Exception:
        pass

    # Build final list for summary (CSV is already written)
    shopify_results = [r for r in all_shopify if r["shopify"]["tier"] != "SKIP"]
    shopify_results.sort(key=lambda x: x["shopify"]["score"], reverse=True)

    # Summary
    print(f"\n{'='*70}")
    print(f"  RESULTS")
    print(f"{'='*70}")
    print(f"  Businesses processed:   {total}")
    print(f"  Domains found:          {domains_found} ({domains_found*100//max(total,1)}%)")
    print(f"  Shopify stores found:   {shopify_found}")
    skipped = len(all_shopify) - len(shopify_results)
    if skipped:
        print(f"  Skipped (<5 products):  {skipped}")

    if shopify_results:
        tier_counts = {"HOT": 0, "WARM": 0, "COOL": 0, "COLD": 0, "SKIP": 0}
        for r in shopify_results:
            tier_counts[r["shopify"]["tier"]] += 1

        print(f"\n  HOT  (50+):  {tier_counts['HOT']}")
        print(f"  WARM (30-49): {tier_counts['WARM']}")
        print(f"  COOL (15-29): {tier_counts['COOL']}")
        print(f"  COLD (0-14):  {tier_counts['COLD']}")
        print(f"\n  Output: {output_path}")

        print(f"\n  TOP SHOPIFY STORES FOUND:")
        for r in shopify_results[:10]:
            biz = r["business"]
            s = r["shopify"]
            print(f"  {s['score']:>3}pts {s['tier']:<5}  {biz['name'][:35]:<35}  {r['domain']}")
    else:
        print(f"\n  No Shopify stores found in this batch.")
        print(f"  Try increasing --limit or --download-days")

    print()


if __name__ == "__main__":
    main()
