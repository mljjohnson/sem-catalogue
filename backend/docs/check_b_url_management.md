# check=b URL Management System

## Overview

This document describes how the system manages check=b URL variants (e.g., `?check=b` query parameter) for gradual CMS migrations.

## Problem Statement

Forbes uses `?check=b` URL variants to A/B test new CMS implementations. During migration:
- Both regular URL and `?check=b` URL are active
- They represent the same content but different CMS implementations
- BigQuery aggregates sessions WITHOUT query parameters
- We need to show both URLs with synchronized session data
- Business team needs control over when variants are retired

## Solution: Airtable-Controlled Lifecycle

### The `new_cms_variant` Flag

**Airtable Field**: `New CMS Variant` (checkbox)
**Database Column**: None! (uses existing `page_status` column)

This flag controls the entire lifecycle of check=b URLs by mapping to `page_status`:

| Airtable Flag | Database `page_status` | Behavior |
|---------------|------------------------|----------|
| `true` | Active | check=b URL visible, sessions synced from base URL |
| `false` | Paused | check=b URL hidden from UI |

### Why This Approach?

✅ **Business team has control** - No code changes needed  
✅ **No new database column** - Uses existing `page_status` field  
✅ **Gradual rollout** - Can retire URLs individually  
✅ **Reversible** - Can re-activate if needed  
✅ **Automatic** - Runs daily as part of scheduled tasks  
✅ **Accurate** - Sessions always match base URL  

## Data Flow

### Daily Task Sequence

1. **Airtable Sync** (`scheduled_airtable_sync_optimized.py`)
   - Fetches all records from Airtable
   - For each record:
     - Always syncs the base URL from `DE: Landing Page`
     - If `new_cms_variant = true`: 
       - Also syncs check=b URL from `New CMS URL`
       - Sets check=b URL's `page_status = Active`
     - If `new_cms_variant = false`:
       - Sets any existing check=b URLs to `page_status = Paused`

2. **Regular Sessions Sync** (`sync_sessions_from_bigquery.py`)
   - Fetches BigQuery data (query params are stripped)
   - Updates sessions for **base URLs only**
   - Does NOT match check=b URLs (they have query params)

3. **check=b Sessions Sync** (`check_and_sync_check_b_sessions.py`) ⭐ NEW
   - Finds all check=b URLs with `page_status = Active`
   - Copies sessions from base URL to check=b URL
   - ALWAYS updates (no condition check)
   - Note: Retired variants already have `page_status = Paused` (set by Airtable sync)

4. **Low Sessions Check** (`check_low_sessions_db.py`)
   - Checks all URLs for low traffic
   - Marks URLs as Paused if below threshold

5. **LLM Cataloguing** (`process_uncatalogued.py`)
   - Catalogs new URLs added by Airtable sync

## Database Schema

### `pages_sem_inventory` Table

**No new columns needed!** Uses existing `page_status` column:

```sql
page_status VARCHAR(50)  -- 'Active', 'Paused', or NULL
```

This column is:
- Set during Airtable sync based on `new_cms_variant` flag
- 'Active' = check=b URL should be visible and synced
- 'Paused' = check=b URL is retired, hidden from UI

## Configuration in Airtable

### For NEW Check=b Variants

1. Set `New CMS Variant` = ✓ (checked)
2. Set `New CMS URL` = full URL with `?check=b`
3. Both URLs will appear in the catalogue with same sessions

### For RETIRED Check=b Variants

1. Uncheck `New CMS Variant` (set to ✗)
2. Next day, check=b URL will be marked as Paused
3. URL disappears from UI (only base URL shows)

## Migration Workflow Example

### Phase 1: Launch Check=b Variant
```
Airtable:
  DE: Landing Page: https://www.forbes.com/advisor/l/best-vpn-services
  New CMS Variant: ✓
  New CMS URL: https://www.forbes.com/advisor/l/best-vpn-services?check=b

Database (after daily sync):
  Regular URL: 124,406 sessions
  check=b URL: 124,406 sessions (copied from regular)
  
UI:
  Both URLs visible with same data
```

### Phase 2: Retire Check=b Variant
```
Airtable:
  DE: Landing Page: https://www.forbes.com/advisor/l/best-vpn-services
  New CMS Variant: ✗  (unchecked)
  New CMS URL: https://www.forbes.com/advisor/l/best-vpn-services?check=b

Database (after daily sync):
  Regular URL: 128,651 sessions
  check=b URL: 124,406 sessions, Status: Paused
  
UI:
  Only regular URL visible
```

## Technical Details

### Session Synchronization Logic

The check=b sync script (`check_and_sync_check_b_sessions.py`):

1. Fetches all check=b URLs from database
2. Checks `new_cms_variant` flag for each
3. For active variants:
   ```python
   # ALWAYS copy sessions from base URL
   base_sessions = get_sessions_for(base_url)
   update_sessions(check_b_url, base_sessions)
   ```
4. For retired variants:
   ```python
   # Mark as Paused
   update_status(check_b_url, 'Paused')
   ```

### Why Both URLs Have Same Sessions

- BigQuery strips query parameters before aggregating
- `/advisor/l/best-vpn-services` matches traffic from:
  - `https://www.forbes.com/advisor/l/best-vpn-services`
  - `https://www.forbes.com/advisor/l/best-vpn-services?check=b`
  - Any other query parameters
- Both URLs represent the **same page** in BigQuery
- Sessions are copied to maintain data accuracy

## Files Modified

### New Files
- `backend/docs/check_b_url_management.md` - This documentation

### Modified Files
- `backend/app/services/airtable.py` - Already had `new_cms_variant` field mapping
- `backend/scripts/daily_tasks/scheduled_airtable_sync_optimized.py` - Map flag to page_status
- `backend/scripts/check_and_sync_check_b_sessions.py` - Fixed logic, check page_status
- `backend/scripts/daily_tasks/run_daily_tasks.py` - Added Task 4

## Deployment Steps

### 1. No Database Migration Needed!
Since we're using the existing `page_status` column, no schema changes required.

### 2. Update Airtable
- Review all records with check=b URLs
- Set `New CMS Variant` appropriately
- Fill in `New CMS URL` if missing

### 3. Run Initial Sync
```bash
# Test mode first
python -m scripts.check_and_sync_check_b_sessions --dry-run

# Real run
python -m scripts.check_and_sync_check_b_sessions
```

### 4. Verify
- Check database: check=b URLs have correct `page_status` (Active or Paused)
- Check UI: Both URLs visible for active variants (page_status=Active)
- Check UI: Only base URL visible for retired variants (check=b has page_status=Paused)

## Monitoring

### Daily Task Logs

Check for:
- ✅ Active variants synced
- ✅ Retired variants paused
- ⚠️ Base URL not found errors

### Metrics

- `active_variants`: Count of check=b URLs with `page_status=Active`
- `sessions_copied`: Count of successful session copies
- `base_url_not_found`: Count of check=b URLs missing their base URL

## Troubleshooting

### check=b URL showing different sessions than base URL

**Cause**: check=b sync hasn't run yet  
**Fix**: Wait for daily tasks or run manually:
```bash
python -m scripts.check_and_sync_check_b_sessions
```

### check=b URL not appearing in UI

**Check**:
1. Is `page_status` = `Active` in database?
2. Is `new_cms_variant` = `true` in Airtable?
3. Has Airtable sync run today?
4. Run: `python -m scripts.check_airtable_cms_variant` to verify Airtable data

### Retired check=b URL still showing

**Cause**: Airtable sync hasn't run  
**Fix**: Wait for daily tasks or update `page_status` manually

## Future Enhancements

- [ ] Show "CMS Variant" badge in UI for check=b URLs
- [ ] Show migration status in page details
- [ ] Alert when check=b traffic split changes unexpectedly
- [ ] Dashboard for migration progress across all URLs

## References

- Investigation: `backend/docs/check_b_url_investigation.md`
- BigQuery Query: `backend/app/services/bigquery_page_views.py`
- Session Sync: `backend/scripts/database/sync_sessions_from_bigquery.py`

