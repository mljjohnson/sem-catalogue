# Finding Pages with `data-url` Attributes

This script searches all Airtable URLs for `<a>` tags that contain the `data-url` attribute, which is used for affiliate link tracking.

## Prerequisites

### 1. Install boto3 (if not already installed)
```powershell
cd backend
pip install boto3
```

### 2. Refresh AWS Credentials
Run this script to update your `.env` with fresh AWS credentials:

```powershell
# From the project root
.\refresh_aws_creds.ps1
```

This will:
- Login to AWS SSO (opens browser if needed)
- Export credentials
- Update `backend\.env` with AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, and AWS_SESSION_TOKEN

**Note:** AWS credentials expire after ~12 hours, so you'll need to re-run this if you get authentication errors.

---

## Usage

### Test with a Single URL
```powershell
cd backend
python -m scripts.find_data_url_from_s3 --url "https://www.forbes.com/advisor/l/movie-streaming/"
```

### Test with First 50 URLs (recommended for testing)
```powershell
python -m scripts.find_data_url_from_s3 --limit 50
```

### Run on All Airtable URLs (~2000 URLs, takes ~30-60 minutes)
```powershell
python -m scripts.find_data_url_from_s3
```

### Custom Output Path
```powershell
python -m scripts.find_data_url_from_s3 --limit 100 --output my_results.csv
```

---

## What It Does

1. **Fetches URLs from Airtable** (live, not from CSV)
2. **For each URL:**
   - Queries the Crawler GraphQL API to get the S3 HTML path
   - Fetches the HTML from S3 bucket (`prod-fa-crawler`)
   - Parses HTML with BeautifulSoup
   - Finds all `<a>` tags with `data-url` attribute
   - Extracts:
     - `data-url` value
     - `data-product-name`
     - `data-cta-text` / link text
     - Full `href` value
3. **Shows progress** with ETA
4. **Saves results** to CSV

---

## Output

### Console Output
```
[  15/2000] ( 0.8%) | ETA: 45.2m | https://www.forbes.com/advisor/l/movie-streaming/
  ✅ Found 8 data-url elements
```

### CSV Output (`data_url_check_results.csv`)
```csv
URL,Has data-url,Count,Data URLs,Product Names,Link Texts,Error
https://www.forbes.com/advisor/l/movie-streaming/,True,8,https://sling-tv.pxf.io/...,Sling TV; Hulu,See Plans; View Plans,
```

### Summary
```
📊 RESULTS SUMMARY
================================================================================
Total URLs checked:         50
URLs with data-url:         12 (24.0%)
URLs without data-url:      38 (76.0%)
Errors:                     0
Total time:                 5.2 minutes
Average per URL:            6.24 seconds
```

---

## Troubleshooting

### "Access Denied" or "Invalid Token"
Your AWS credentials have expired. Run:
```powershell
.\refresh_aws_creds.ps1
```

### "Not found in crawler"
The URL hasn't been crawled yet or isn't in the GraphQL database.

### "No HTML path"
The page has been indexed but HTML hasn't been archived to S3 yet.

### Slow Performance
- Use `--limit` to test with fewer URLs first
- Check your internet connection
- AWS credentials might be expired (refresh them)

---

## Example: Finding All Movie Streaming Affiliate Links

```powershell
# Run the check
python -m scripts.find_data_url_from_s3 --url "https://www.forbes.com/advisor/l/movie-streaming/"

# Results:
# ✅ Found 8 data-url elements
#    • See Plans → https://sling-tv.pxf.io/c/1955282/...
#      Product: Sling TV
#    • View Plans → https://www.hulu.com/welcome
#      Product: Hulu
```

---

## Notes

- **Data Source**: S3 bucket `prod-fa-crawler` (region: `eu-west-2`)
- **Airtable**: Fetches live data, not from CSV export
- **Filtering**: Automatically excludes usatoday.com and cnn.com URLs
- **Rate Limiting**: No artificial delays, but processes sequentially
- **Memory**: Low memory usage, processes one URL at a time



