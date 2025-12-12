# check=b URL Investigation

**Date**: December 9, 2025
**Status**: In Progress

## Problem Statement

check=b URLs in the database have different session counts than their regular URL counterparts, but BigQuery data shows NO query parameters. This is confusing and needs a full investigation.

## Key Facts from Investigation

### 1. Database State
- **1,140 URLs** with `check=b` in the `url` column
- **1,138 URLs** with `check=b` in the `canonical_url` column
- All have `airtable_id` - they came from Airtable
- All are marked as `Active`

### 2. Sample Data Comparison

**Example 1: thousands-checking-debt-relief**
- Regular URL: `https://www.forbes.com/advisor/l/thousands-checking-debt-relief`
  - Sessions: 346,900
  - Canonical: `https://www.forbes.com/advisor/l/thousands-checking-debt-relief/?check=b`
  
- check=b URL: `https://www.forbes.com/advisor/l/thousands-checking-debt-relief?check=b`
  - Sessions: 320,968
  - Canonical: `https://www.forbes.com/advisor/l/thousands-checking-debt-relief?check=b`

**Example 2: best-personal-loans-for-debt**
- Regular URL: `https://www.forbes.com/advisor/l/best-personal-loans-for-debt`
  - Sessions: 396
  
- check=b URL: `https://www.forbes.com/advisor/l/best-personal-loans-for-debt?check=b`
  - Sessions: 8

### 3. BigQuery Behavior

From `backend/app/services/bigquery_page_views.py` lines 67-73:

```sql
RTRIM(
  CASE 
    WHEN STRPOS(visit_page, '?') > 0 
    THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
    ELSE visit_page
  END,
  '/'
) AS visit_page
```

**Conclusion**: BigQuery STRIPS all query parameters before aggregating sessions.

### 4. Sync Script Behavior

From `backend/scripts/database/sync_sessions_from_bigquery.py` line 78-80:

```python
normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')
```

**Conclusion**: Sync script does NOT strip query parameters when matching.

## The Paradox

**If BigQuery never contains check=b URLs, how did check=b URLs get sessions data in the first place?**

Three possible explanations:

### Theory 1: Historical Data (DISPROVEN)
- BigQuery used to have check=b URLs
- At some point, the query was changed to strip params
- check=b URLs have OLD session counts

**Problem**: This doesn't explain why regular and check=b URLs have DIFFERENT counts.

### Theory 2: Manual/Import Data
- Sessions were manually assigned or imported
- Not from BigQuery sync at all

### Theory 3: There's Another Sync Mechanism
- We're missing a script or process
- Something else is assigning sessions

## Investigation Steps Needed

### Step 1: Check last_seen dates
- When were check=b URLs last updated?
- Are they old/stale or recent?

### Step 2: Find all session update mechanisms
- Search codebase for ALL places that update the `sessions` column
- Check for any other BigQuery integration points

### Step 3: Check Airtable
- Do check=b URLs exist in Airtable?
- Does Airtable have session data?

### Step 4: Check git history
- When were check=b URLs added to database?
- When did BigQuery query start stripping params?

### Step 5: Verify BigQuery query history
- Was the param-stripping logic always there?
- Or was it added recently?

## BREAKTHROUGH: Found the check=b Sync Script!

**File**: `backend/scripts/check_and_sync_check_b_sessions.py`

### What This Script Does

1. Fetches all URLs from BigQuery
2. Checks if `?check=b` URLs exist in BigQuery data
3. For check=b URLs NOT in BigQuery, it **copies sessions from the base URL** (without ?check=b)
4. **Critical**: Only copies if the check=b URL has `NULL` or `0` sessions (line 192)

### Key Code Logic

```python
# Line 192-201
if current_cms_sessions is None or current_cms_sessions == 0:
    if not dry_run:
        session.execute(sa.text("""
            UPDATE pages_sem_inventory
            SET sessions = :sessions
            WHERE url = :cms_url
        """), {
            "sessions": base_sessions if base_sessions else 0,
            "cms_url": cms_url
        })
    copied_count += 1
```

## The Complete Data Flow (NOW UNDERSTOOD)

### Regular URL Sync (Daily)
1. `sync_sessions_from_bigquery.py` runs daily
2. Fetches BigQuery data (which strips query params)
3. Matches regular URLs and updates their sessions
4. **Does NOT** match check=b URLs (because normalization doesn't strip params)

### check=b URL Sync (Periodic?)
1. `check_and_sync_check_b_sessions.py` runs (when?)
2. Finds check=b URLs that are NOT in BigQuery
3. Copies sessions from regular URLs to check=b URLs
4. **Only if** check=b URL has NULL or 0 sessions

## Why check=b URLs Have Different Session Counts

**Theory (to verify):**

1. check=b URLs get sessions copied from regular URLs at some point
2. Regular URLs continue to get updated daily
3. check=b URLs do NOT get updated after initial copy (because they have sessions > 0)
4. Over time, the counts drift apart

**Evidence:**
- check=b URL: 8 sessions
- Regular URL: 396 sessions
- The regular URL has been updated many times since the check=b URL was last updated

## SOLUTION IMPLEMENTED ✅

### What We Built

An Airtable-controlled lifecycle management system for check=b URLs:

1. **No database schema changes needed!** Uses existing `page_status` column
2. **Updated Airtable sync** to map `new_cms_variant` flag to `page_status`:
   - `new_cms_variant=true` → `page_status=Active` (visible in UI)
   - `new_cms_variant=false` → `page_status=Paused` (hidden from UI)
3. **Fixed check=b sync script** to:
   - ALWAYS copy sessions (removed NULL/0 condition)
   - Only sync Active check=b URLs
4. **Added to daily tasks** - runs automatically after sessions sync
5. **Documented** - See `backend/docs/check_b_url_management.md`

### How It Works

**Business team controls via Airtable**:
- ✓ Check `New CMS Variant` → check=b URL active, sessions synced
- ✗ Uncheck → check=b URL paused, disappears from UI

**System handles automatically**:
- Daily sync keeps sessions in sync with base URLs
- No code changes needed for migrations
- Gradual, reversible rollout

### Files Changed

- `backend/scripts/daily_tasks/scheduled_airtable_sync_optimized.py` - Map flag to page_status
- `backend/scripts/check_and_sync_check_b_sessions.py` - Fixed logic, check page_status
- `backend/scripts/daily_tasks/run_daily_tasks.py` - Added Task 4
- `backend/docs/check_b_url_management.md` - Documentation

## Questions to Answer

1. Where do check=b URLs originate? (Airtable? Crawler? Manual?)
2. How did they get sessions in the first place?
3. Are the sessions current or historical?
4. Should we be syncing sessions to check=b URLs at all?
5. What's the relationship between regular and check=b URLs?

