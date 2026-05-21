# S3 Configuration for Internal Linking Tool

This document explains how to configure the S3-first scraping approach for the Internal Linking Tool.

## Overview

The tool now uses a two-tier approach for web scraping:
1. **Primary**: Check S3 bucket for archived HTML content
2. **Fallback**: Use ScrapingBee API if S3 content is not available

## Required Environment Variables

### S3 Configuration
```bash
# Hardcoded values (no environment variables needed)
S3_ARCHIVE_BUCKET=prod-fa-crawler  # Hardcoded
AWS_REGION=eu-west-2               # Hardcoded

# Optional (for local development)
AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
AWS_SESSION_TOKEN=your-session-token  # Only if using temporary credentials

# Optional (for custom S3 endpoints)
AWS_S3_ENDPOINT_URL=https://your-custom-s3-endpoint.com  # Set to "none" to disable
```

### ScrapingBee Configuration
```bash
# Required (fallback)
SCRAPINGBEE_API_KEY=your-scrapingbee-api-key
```

### Environment Detection
```bash
# Optional (for environment detection)
ENVIRONMENT=production  # or "dev", "development", "local"
```

## S3 Bucket Structure

The tool expects HTML files to be stored in S3 with the following key structure:

```
s3://your-bucket-name/
├── www.forbes.com/
│   ├── index.html
│   ├── advisor/
│   │   ├── credit-cards/
│   │   │   ├── best-travel-credit-cards/
│   │   │   │   └── index.html
│   │   │   └── index.html
│   │   └── index.html
│   └── business/
│       └── index.html
```

### Key Generation Rules

1. **Forbes.com normalization**: `forbes.com` → `www.forbes.com`
2. **Path handling**: 
   - If path ends with `.html` → use as-is
   - Otherwise → append `/index.html`
3. **Examples**:
   - `https://forbes.com/advisor/credit-cards/` → `www.forbes.com/advisor/credit-cards/index.html`
   - `https://www.forbes.com/article.html` → `www.forbes.com/article.html`

## AWS Credentials

### Production (ECS)
- Uses IAM task role automatically
- No additional configuration needed
- Ensure the task role has S3 read permissions

### Development (Local)

The `prod-fa-crawler` bucket is accessed through short-lived session credentials (typically ~8 hours). The repo ships with helper scripts that automate the refresh flow — prefer those over editing `.env` by hand.

#### Prerequisites

1. **AWS CLI v2** installed and on `PATH`. Verify with `aws --version`.
2. **An SSO profile named `forbes`** configured locally. All helper scripts assume this profile name. First-time setup:

   ```powershell
   aws configure sso --profile forbes
   ```

   You'll be prompted for:
   - SSO start URL (the Forbes AWS access portal URL — ask a teammate if you don't have it)
   - SSO region (typically `eu-west-2`)
   - Account / role selection — pick the account containing `prod-fa-crawler` and the role with read access (e.g. `Enterprise_Crawler_S3_Access`)
   - CLI default region: `eu-west-2`

3. **A `backend/.env` file** exists. The refresh scripts update credential lines in place but won't create the file from scratch.

#### Option A — Automated refresh (recommended)

Single refresh before a working session:

```powershell
.\backend\scripts\aws\refresh_aws_creds.ps1
```

This runs `aws sso login --profile forbes` (opens a browser if your SSO session has expired), then writes `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` into `backend/.env`.

For long-running batch jobs, start the background auto-refresher (re-runs every 50 minutes so tokens never expire mid-run):

```powershell
.\backend\scripts\aws\start_cred_refresh.ps1
```

To refresh and run a Python script in one step:

```powershell
.\backend\scripts\aws\run_with_fresh_creds.ps1 <script.py> [args...]
```

#### Option B — Manual paste from AWS Console (PIM fallback)

Use this if `aws sso login` isn't set up or your SSO access goes through Privileged Identity Management:

1. In the AWS Console, open **"Get credentials"** for the `Enterprise_Crawler_S3_Access` role.
2. Switch to the **Windows** tab and click the copy button (it copies all three `SET AWS_...` commands to your clipboard).
3. Run:

   ```powershell
   .\backend\scripts\aws\paste_aws_creds.ps1
   ```

   The script parses the clipboard and writes the three keys into `backend/.env`.

#### Option C — Fully manual

Edit `backend/.env` directly with the three values from whatever source you have. The S3 client picks them up on next request via the live `.env` reload at [s3_scraper_service.py:67-99](../app/services/s3_scraper_service.py#L67-L99).

#### Verifying credentials work

```powershell
# Confirms the SSO session is alive and shows the assumed role
aws sts get-caller-identity --profile forbes

# Smoke-test the bucket (should list keys without error)
aws s3 ls s3://prod-fa-crawler/www.forbes.com/ --profile forbes
```

#### Recognising expired credentials

The S3 client at [s3_scraper_service.py:165-167](../app/services/s3_scraper_service.py#L165-L167) explicitly handles `ExpiredToken`, `InvalidToken`, and `KMS.AccessDeniedException` by re-reading `.env` once and retrying. If you see those error codes in the logs *and* the retry also fails, the `.env` itself is stale — re-run `refresh_aws_creds.ps1`.

Typical symptoms of stale creds in logs:

```
[S3] Token expired/invalid (ExpiredToken). Triggering refresh.
[S3] CRITICAL: Token did not change after reload! .env might be stale.
```

## IAM Permissions

The ECS task role needs the following S3 permissions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject"
            ],
            "Resource": "arn:aws:s3:::your-bucket-name/*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:ListBucket"
            ],
            "Resource": "arn:aws:s3:::your-bucket-name"
        }
    ]
}
```

## Benefits

1. **Faster Response**: S3 lookup is much faster than live scraping
2. **Cost Effective**: Reduces ScrapingBee API calls
3. **Reliability**: S3 provides consistent, cached content
4. **Rate Limiting**: Avoids hitting ScrapingBee rate limits
5. **Offline Capability**: Works even if target sites are down

## Fallback Behavior

If S3 lookup fails, the tool automatically falls back to ScrapingBee with multiple retry configurations:

1. **First attempt**: JavaScript rendering enabled, premium proxy
2. **Second attempt**: No JavaScript, premium proxy
3. **Third attempt**: No JavaScript, standard proxy

## ECS Configuration

**Note**: S3 bucket and region are hardcoded, so no additional environment variables are needed for S3 configuration. Only the following are required:

```json
{
    "environment": [
        {
            "name": "SCRAPINGBEE_API_KEY",
            "value": "your-scrapingbee-api-key"
        },
        {
            "name": "ENVIRONMENT",
            "value": "production"
        }
    ]
}
```

## Monitoring

The tool logs all S3 operations with detailed information:
- S3 bucket access attempts
- Key lookup results
- Fallback to ScrapingBee
- Error details and request IDs

Check the application logs for S3-related messages prefixed with `[S3]` and `[WebFetch]`.
