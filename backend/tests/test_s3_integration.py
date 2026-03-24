#!/usr/bin/env python3
"""
Test script for S3 integration in sem-catalogue.
Tests S3 HTML retrieval functionality.

Usage:
    python -m tests.test_s3_integration [url]
    
Example:
    python -m tests.test_s3_integration "https://www.forbes.com/advisor/credit-cards/best-travel-credit-cards/"
"""
import sys
import asyncio
from pathlib import Path

# Add backend to path (go up one level from tests folder)
backend_path = Path(__file__).parent.parent
sys.path.insert(0, str(backend_path))

from app.utils.s3_utils import fetch_html_from_s3, possible_s3_keys_for_url, _create_s3_client
from app.crawler.scrape import fetch_html
from app.core.config import settings
from loguru import logger


def test_s3_key_generation():
    """Test S3 key generation for various URL formats."""
    print("\n" + "="*80)
    print("TEST 1: S3 Key Generation")
    print("="*80)
    
    test_urls = [
        "https://www.forbes.com/advisor/credit-cards/best-travel-credit-cards/",
        "https://forbes.com/advisor/credit-cards/best-travel-credit-cards/",
        "https://www.forbes.com/advisor/credit-cards/best-travel-credit-cards.html",
        "https://www.forbes.com/advisor/l/appliance-home-warranty-b/?check=b",
        "https://www.forbes.com/advisor/l/appliance-home-warranty-b/",
        "https://www.forbes.com/advisor/?utm_source=test&utm_medium=email",
        "https://www.forbes.com/advisor/",
        "https://www.forbes.com/",
    ]
    
    for url in test_urls:
        keys = possible_s3_keys_for_url(url)
        print(f"\nURL: {url}")
        print(f"  Generated S3 keys:")
        for i, key in enumerate(keys, 1):
            print(f"    {i}. {key}")


def test_s3_client_creation():
    """Test S3 client creation."""
    print("\n" + "="*80)
    print("TEST 2: S3 Client Creation")
    print("="*80)
    
    try:
        s3_client = _create_s3_client()
        print("✅ S3 client created successfully")
        print(f"   Region: {s3_client.meta.region_name}")
        print(f"   Endpoint: {s3_client.meta.endpoint_url or 'default'}")
        
        # Try to get caller identity to verify credentials
        try:
            import boto3
            sts = boto3.client('sts', region_name=s3_client.meta.region_name)
            identity = sts.get_caller_identity()
            print(f"   AWS Account: {identity.get('Account', 'N/A')}")
            print(f"   AWS User/Role: {identity.get('Arn', 'N/A')}")
        except Exception as e:
            print(f"   ⚠️ Could not verify credentials: {e}")
            
    except Exception as e:
        print(f"❌ Failed to create S3 client: {e}")
        return False
    
    return True


def test_s3_bucket_access():
    """Test S3 bucket access."""
    print("\n" + "="*80)
    print("TEST 3: S3 Bucket Access")
    print("="*80)
    
    bucket = settings.s3_archive_bucket
    if not bucket:
        print("⚠️ S3_ARCHIVE_BUCKET not set in environment")
        print("   Set S3_ARCHIVE_BUCKET environment variable to test bucket access")
        return False
    
    print(f"Bucket: {bucket}")
    
    try:
        s3_client = _create_s3_client()
        
        # Try to list objects (with limit)
        try:
            response = s3_client.list_objects_v2(Bucket=bucket, MaxKeys=5)
            objects = response.get('Contents', [])
            print(f"✅ Bucket accessible")
            print(f"   Found {len(objects)} objects (showing first 5)")
            for obj in objects[:5]:
                print(f"     - {obj['Key']} ({obj['Size']} bytes, modified: {obj['LastModified']})")
        except Exception as e:
            print(f"⚠️ Could not list objects: {e}")
            print("   (This might be a permissions issue, but bucket might still be accessible)")
            
    except Exception as e:
        print(f"❌ Failed to access bucket: {e}")
        return False
    
    return True


def test_s3_fetch(url: str):
    """Test fetching HTML from S3."""
    print("\n" + "="*80)
    print("TEST 4: S3 HTML Fetch")
    print("="*80)
    
    bucket = settings.s3_archive_bucket
    if not bucket:
        print("⚠️ S3_ARCHIVE_BUCKET not set in environment")
        return False
    
    print(f"URL: {url}")
    print(f"Bucket: {bucket}")
    
    # Show what keys will be tried
    keys = possible_s3_keys_for_url(url)
    print(f"\nS3 keys to try:")
    for i, key in enumerate(keys, 1):
        print(f"  {i}. s3://{bucket}/{key}")
    
    print(f"\nAttempting fetch...")
    try:
        html, s3_lm = fetch_html_from_s3(url)
        if html:
            print(f"✅ Successfully fetched HTML from S3")
            print(f"   Size: {len(html)} bytes")
            if s3_lm:
                print(f"   S3 LastModified: {s3_lm.isoformat()}")
            print(f"   First 200 chars: {html[:200]}...")
            return True
        else:
            print(f"❌ HTML not found in S3 (returned None)")
            print(f"   This is expected if the URL hasn't been archived yet")
            return False
    except Exception as e:
        print(f"❌ Error fetching from S3: {e}")
        import traceback
        traceback.print_exc()
        return False


async def test_full_integration(url: str):
    """Test full integration: S3 first, then ScrapingBee fallback."""
    print("\n" + "="*80)
    print("TEST 5: Full Integration (S3 → ScrapingBee)")
    print("="*80)
    
    print(f"URL: {url}")
    print(f"\nCalling fetch_html() which should:")
    print(f"  1. Try S3 first")
    print(f"  2. Fall back to ScrapingBee if S3 fails")
    
    try:
        status, html, resolved_url = await fetch_html(url, render_js=True)
        
        print(f"\n✅ Fetch completed")
        print(f"   Status: {status}")
        print(f"   HTML size: {len(html)} bytes")
        print(f"   Resolved URL: {resolved_url or url}")
        
        if status == 200 and len(html) > 1000:
            print(f"   ✅ Got valid HTML content")
        else:
            print(f"   ⚠️ HTML might be incomplete or error page")
            
        return True
    except Exception as e:
        print(f"❌ Error in fetch_html: {e}")
        import traceback
        traceback.print_exc()
        return False


def print_configuration():
    """Print current configuration (only keys, never values for security)."""
    print("\n" + "="*80)
    print("CONFIGURATION")
    print("="*80)
    
    print(f"AWS_REGION: {'Set' if settings.aws_region else 'Not set'}")
    print(f"AWS_S3_ENDPOINT_URL: {'Set' if settings.aws_s3_endpoint_url else 'Not set (using default)'}")
    print(f"AWS_ACCESS_KEY_ID: {'Set' if settings.aws_access_key_id else 'Not set'}")
    print(f"AWS_SECRET_ACCESS_KEY: {'Set' if settings.aws_secret_access_key else 'Not set'}")
    print(f"AWS_SESSION_TOKEN: {'Set' if settings.aws_session_token else 'Not set'}")
    print(f"S3_ARCHIVE_BUCKET: {'Set' if settings.s3_archive_bucket else 'Not set'}")
    print(f"SCRAPINGBEE_API_KEY: {'Set' if settings.scrapingbee_api_key else 'Not set'}")
    
    try:
        from app.core.environment import env
        print(f"\nEnvironment:")
        print(f"  is_local: {env.is_local}")
        print(f"  is_development: {env.is_development}")
        print(f"  is_staging: {env.is_staging}")
        print(f"  is_production: {env.is_production}")
    except Exception as e:
        print(f"\n⚠️ Error accessing environment: {e}")
        import traceback
        traceback.print_exc()


async def main():
    """Run all tests."""
    try:
        print("\n" + "="*80)
        print("S3 INTEGRATION TEST SUITE")
        print("="*80)
        
        # Print configuration
        print_configuration()
        
        # Test 1: Key generation
        test_s3_key_generation()
        
        # Test 2: Client creation
        client_ok = test_s3_client_creation()
        if not client_ok:
            print("\n⚠️ S3 client creation failed. Check your AWS credentials.")
            return
        
        # Test 3: Bucket access
        bucket_ok = test_s3_bucket_access()
        if not bucket_ok:
            print("\n⚠️ S3 bucket access failed. Check S3_ARCHIVE_BUCKET and permissions.")
        
        # Test 4 & 5: Fetch tests (if URL provided)
        url = sys.argv[1] if len(sys.argv) > 1 else None
        if not url:
            print("\n" + "="*80)
            print("NOTE: No URL provided for fetch tests")
            print("="*80)
            print("To test S3 fetch, provide a URL as argument:")
            print("  python -m tests.test_s3_integration 'https://www.forbes.com/advisor/credit-cards/best-travel-credit-cards/'")
            return
        
        # Test 4: S3 fetch only
        s3_fetch_ok = test_s3_fetch(url)
        
        # Test 5: Full integration
        if settings.scrapingbee_api_key:
            await test_full_integration(url)
        else:
            print("\n⚠️ SCRAPINGBEE_API_KEY not set, skipping full integration test")
        
        print("\n" + "="*80)
        print("TEST SUMMARY")
        print("="*80)
        print(f"S3 Client: {'✅' if client_ok else '❌'}")
        print(f"S3 Bucket Access: {'✅' if bucket_ok else '❌'}")
        print(f"S3 Fetch: {'✅' if s3_fetch_ok else '❌ (might be expected if URL not archived)'}")
        print("\n" + "="*80)
    except Exception as e:
        print(f"\n❌ Error in main(): {e}")
        import traceback
        traceback.print_exc()
        raise


if __name__ == "__main__":
    # Configure logger to show INFO level
    logger.remove()
    logger.add(sys.stderr, level="INFO", format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <level>{message}</level>")
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n⚠️ Test interrupted by user")
    except Exception as e:
        print(f"\n\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

