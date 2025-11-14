#!/usr/bin/env python3
"""List S3 files that might match a pattern to see how query parameters are stored."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.utils.s3_utils import _create_s3_client
from app.core.config import settings

def list_s3_files(prefix: str, max_keys: int = 20):
    """List S3 files with a given prefix."""
    bucket = settings.s3_archive_bucket
    if not bucket:
        print("⚠️ S3_ARCHIVE_BUCKET not set")
        return
    
    print(f"🔍 Listing files in s3://{bucket}/{prefix}*")
    s3 = _create_s3_client()
    
    try:
        response = s3.list_objects_v2(
            Bucket=bucket,
            Prefix=prefix,
            MaxKeys=max_keys
        )
        
        objects = response.get('Contents', [])
        if objects:
            print(f"\n✅ Found {len(objects)} files:")
            for obj in objects:
                key = obj['Key']
                size = obj['Size']
                modified = obj['LastModified']
                print(f"  - {key} ({size} bytes, {modified})")
        else:
            print(f"\n❌ No files found with prefix: {prefix}")
            
    except Exception as e:
        print(f"❌ Error listing files: {e}")

if __name__ == "__main__":
    # Try to find files related to appliance-home-warranty-b
    prefix = "www.forbes.com/advisor/l/appliance-home-warranty-b"
    list_s3_files(prefix, max_keys=50)

