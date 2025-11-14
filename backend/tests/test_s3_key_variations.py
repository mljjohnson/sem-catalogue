#!/usr/bin/env python3
"""
Test different S3 key variations to see which format matches what's actually stored.
"""
import sys
from pathlib import Path
from urllib.parse import urlparse, quote, unquote

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.utils.s3_utils import _create_s3_client, possible_s3_keys_for_url
from app.core.config import settings
import boto3
from botocore.exceptions import ClientError

def test_key_variations(url: str):
    """Test different S3 key format variations."""
    print(f"\n{'='*80}")
    print(f"Testing S3 key variations for: {url}")
    print(f"{'='*80}")
    
    p = urlparse(url)
    host = "www.forbes.com" if "forbes.com" in p.netloc else p.netloc
    path = (p.path or "/").strip("/")
    
    # Generate all possible key variations
    variations = []
    
    # 1. Current implementation: query after index.html
    if path:
        base = f"{host}/{path}"
        if path.endswith(".html"):
            variations.append(f"{base}?{p.query}" if p.query else base)
        else:
            variations.append(f"{base.rstrip('/')}/index.html?{p.query}" if p.query else f"{base.rstrip('/')}/index.html")
    else:
        variations.append(f"{host}/index.html?{p.query}" if p.query else f"{host}/index.html")
    
    # 2. Query before index.html (as directory)
    if p.query and path:
        base = f"{host}/{path}"
        if not path.endswith(".html"):
            variations.append(f"{base.rstrip('/')}/?{p.query}/index.html")
    
    # 3. Query URL-encoded
    if p.query and path:
        base = f"{host}/{path}"
        encoded_query = quote(p.query, safe='=&')
        if not path.endswith(".html"):
            variations.append(f"{base.rstrip('/')}/index.html?{encoded_query}")
    
    # 4. Query in filename (encoded)
    if p.query and path:
        base = f"{host}/{path}"
        if not path.endswith(".html"):
            # Encode the query for filename
            safe_query = p.query.replace('=', '_').replace('&', '_')
            variations.append(f"{base.rstrip('/')}/index_{safe_query}.html")
    
    # 5. Without query (fallback)
    if path:
        base = f"{host}/{path}"
        if path.endswith(".html"):
            variations.append(base)
        else:
            variations.append(f"{base.rstrip('/')}/index.html")
    
    print(f"\nGenerated {len(variations)} key variations:")
    for i, key in enumerate(variations, 1):
        print(f"  {i}. {key}")
    
    # Try to access each variation
    bucket = settings.s3_archive_bucket
    if not bucket:
        print("\n⚠️ S3_ARCHIVE_BUCKET not set")
        return
    
    print(f"\n🔍 Testing access to bucket: {bucket}")
    s3 = _create_s3_client()
    
    found_keys = []
    for key in variations:
        try:
            obj = s3.head_object(Bucket=bucket, Key=key)
            size = obj.get('ContentLength', 0)
            print(f"  ✅ FOUND: s3://{bucket}/{key} ({size} bytes)")
            found_keys.append(key)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            if code != "404":
                print(f"  ⚠️  Error ({code}): {key}")
    
    if found_keys:
        print(f"\n✅ Found {len(found_keys)} matching key(s)!")
        print(f"   Correct format appears to be: {found_keys[0]}")
    else:
        print(f"\n❌ No matching keys found. File may not exist in S3 yet.")
        print(f"   Current implementation uses: {variations[0]}")

if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else "https://www.forbes.com/advisor/l/appliance-home-warranty-b/?check=b"
    test_key_variations(url)

