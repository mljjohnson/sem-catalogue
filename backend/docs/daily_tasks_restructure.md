# Daily tasks restructure — proposed changes (design, not yet built)

Status: **proposal only.** Deployment of the daily-task changes is explicitly
deferred. This doc records the intended restructure + reasoning so we can build
it deliberately when ready. The brand-refresh backfill (`refresh_brands.py`) is
separate and can proceed independently.

Source of truth for current behaviour: `scripts/daily_tasks/run_daily_tasks.py`
(flat 1→7 sequence, version 3.2.0).

---

## Goals (from the three requirements)

1. **One BigQuery sessions pull**, not two — it already contains both SEM and
   Content/SEO pages.
2. **Add Content-side "updated pages" checks** (Crawler + Airtable), mirroring
   the SEM ones, and make the SEM/Content split **very clear** in the
   orchestrator.
3. **Task 7 is wrong** — it runs the legacy spreadsheet cataloguer; wire in the
   **deterministic** cataloguer for Content instead.

---

## Current state (verified in code)

| # | Task today | Function | Writes | Notes |
|---|---|---|---|---|
| 1 | Airtable sync | `sync_airtable_data()` (`scheduled_airtable_sync_optimized.py`) | `pages_sem_inventory` | **SEM Airtable table only** |
| 2 | Crawler + Partner Hubs update check | `check_updated_urls(days=1)` | `pages_sem_inventory` | **SEM only** — marks rows for recatalogue |
| 3 | Sessions sync (SEM) | `sync_sessions()` | `pages_sem_inventory` | BQ pull #1, **listicle-only** (`LIKE '%/l/%'`) |
| 4 | check=b sessions | `check_and_sync_check_b_sessions()` | `pages_sem_inventory` | SEM, no BQ pull (reuses cache) |
| 5 | Low sessions | `check_and_update_low_sessions_db()` | `pages_sem_inventory` | SEM, DB-only |
| 5b | Sessions sync (Content) | `sync_content_sessions()` | `content_pages` | **BQ pull #2, all-paths** (`LISTICLE_PATH_ONLY=false`) |
| 6 | LLM cataloguing (SEM) | `process_uncatalogued()` | SEM tables | active SEM path |
| 7 | Content catalogue batch | `run_content_catalogue_from_file()` | `content_pages` / `content_listings` (LEGACY) | reads bundled `Working Finserve URLs` xlsx; uses `process_content_url` (legacy engine) |

Three problems fall straight out of this table:

- **Two BigQuery pulls (Tasks 3 and 5b).** Each constructs its own
  `BigQueryIntegrationService()`, so each calls `run_page_views_analysis()` →
  two billed queries. The *only* query difference is one clause:
  `bigquery_page_views.py:150` adds `AND visit_page LIKE '%/l/%'` when
  `BQ_SESSIONS_LISTICLE_PATH_ONLY=true`. **The all-paths result (Task 5b) is a
  strict superset of the listicle-only result (Task 3).** One all-paths pull can
  feed both matchers.
- **Content has no Crawler/Airtable update checks.** Task 2 only marks
  `pages_sem_inventory`. The Content Airtable is a *different table/base*
  (`AIRTABLE_SEO_TABLE_ID`, service `content_airtable.py` → `content_pages`) and
  is only reachable today via the `content_airtable_sync` API route — not the
  cron.
- **Task 7 uses the legacy engine.** `run_content_catalogue_from_file` →
  `process_content_url` writes `content_pages`/`content_listings`. The pipeline
  you actually use (the Catalogue button) is the **beta** path:
  `content_beta_runs` populated by `extract_deterministic`.

### Airtable: SEM vs SEO are separate

- SEM: `AIRTABLE_BASE_ID` + `AIRTABLE_TABLE_ID` → `app/services/airtable.py` →
  `pages_sem_inventory`.
- SEO/Content: `AIRTABLE_SEO_BASE_ID` + `AIRTABLE_SEO_TABLE_ID` →
  `app/services/content_airtable.py` → `content_pages`. Config comment: *"SEO /
  Content Catalogue base (different from SEM)"*. Falls back to `AIRTABLE_BASE_ID`
  for the base only; the **table id is always distinct**.

So "Airtable sync" is two independent syncs against two tables. The daily job
runs only the SEM one today.

---

## Proposed structure — three clearly-labelled phases

Keep a **single orchestrator** but reorganise into explicit phases so the
SEM/Content split is obvious at a glance (addresses "make it very clear").

### PHASE A — SHARED DISCOVERY
- **A1. Airtable sync (SEM)** — `sync_airtable_data()` → `pages_sem_inventory`.
- **A2. Airtable sync (Content)** — new: run the content Airtable sync
  (`content_airtable.py`, currently only in the `content_airtable_sync` route)
  → `content_pages`. *(New for requirement #2.)*
- **A3. Crawler + Partner Hubs update check** — fetch the deduped updated-URL
  set **once**, then fan out to **both** inventories:
  - SEM: existing `pages_sem_inventory` marking (unchanged).
  - Content: new — intersect updated URLs with tracked content URLs and enqueue
    them for (re)cataloguing. *(New for requirement #2.)*
- **A4. ONE BigQuery sessions pull (all paths)** — fetch the dataframe once with
  `BQ_SESSIONS_LISTICLE_PATH_ONLY=false`, then match into **both**
  `pages_sem_inventory` (SEM) and `content_pages` (Content). Then the SEM-only
  followups that reuse the same cache: check=b copy (A5) and low-sessions (A6).
  *(Requirement #1.)*

### PHASE B — SEM CATALOGUING
- **B1. LLM cataloguing** — `process_uncatalogued()` (unchanged).

### PHASE C — CONTENT CATALOGUING
- **C1. Deterministic cataloguing** — replace Task 7. Catalogue the new/updated
  + uncatalogued content URLs via `extract_deterministic` (the beta path →
  `content_beta_runs`), **not** the spreadsheet + legacy engine.
  *(Requirement #3.)*
- **C2. Brand refresh** — normalise the day's new/updated `brand==product`
  strings same-day. Only unseen strings hit the fixer LLM (persistent
  `brand_overrides` map). **Importable entry point is ready** —
  `run_brand_refresh()` in `scripts/database/refresh_brands.py` (the CLI
  `main()` is a thin wrapper over it), so wire it in like the other tasks:

  ```python
  from scripts.database.refresh_brands import run_brand_refresh
  # tail of Phase C, after C1 has written the day's content_beta_runs:
  stats = run_brand_refresh(since_hours=48, apply=True)  # dry-run if apply=False
  all_stats["brand_refresh"] = stats  # stats is a JSON-able dict for task_log
  ```

  `since_hours=48` scopes it to recently-catalogued URLs; `use_llm=False`
  re-applies the existing map without any OpenAI call. It opens its own DB
  session and ensures `brand_overrides` exists, so it's self-contained.
  Equivalent CLI for manual runs: `refresh_brands.py --since-hours 48 --apply`.

---

## Implementation notes / decisions to make

### #1 — one BQ pull (low risk)
Give `sync_sessions()` and `sync_content_sessions()` an optional pre-fetched
`df=` (or share one `BigQueryIntegrationService` instance — its in-memory
`_bigquery_data_cache` already makes a second `get_page_sessions_data()` call
free). A thin wrapper does one `get_page_sessions_data(force_refresh=True)` with
all-paths, then calls both matchers. Delete Task 5b as a separate pull.

### #3 — deterministic cataloguer, process wrinkle
The beta queue is normally drained by a long-lived dispatcher started **inside
the FastAPI app** — which is **not** running in the cron process. So the daily
task should call `_run_batch_extraction(jobs, concurrency, engine="deterministic")`
**directly** over the target URLs (self-contained, mirrors how SEM's
`process_uncatalogued` runs standalone), rather than enqueue-and-wait.

### Open question — Content inventory / URL source
SEM's "what to catalogue" is `pages_sem_inventory`. Content's equivalent is
`content_pages` (populated by the content Airtable sync). Decision needed:
**does Phase C source its URL list from `content_pages`, or do we give Content a
beta-native inventory table?** Leaning `content_pages` since it already exists
and the content Airtable sync maintains it.

### Kill switch
`daily_tasks_control` (id=1) already covers "SEM + content batch". The phased
structure keeps the same per-commit kill checks; add checks between the new
Content phase steps.

---

## Not in scope of this doc

- `refresh_brands.py` backfill can run now, independently of this restructure:
  1. `../.venv/bin/python scripts/database/refresh_brands.py --seed-csv ../brand_cleaned.csv --no-llm --apply`
     (seed the map + apply once — the seed is idempotent via upsert).
  2. Ongoing daily: `refresh_brands.py --since-hours 48 --apply`.
- **Fix applied 2026-07-07:** `_fetch_latest_runs` Phase 1 no longer filters on
  `JSON_LENGTH(cards) > 0` — that predicate forced MySQL to read+parse every
  row's `cards` blob over the VPN (10+ min hang on the shared RDS). Empty-card
  runs are now skipped cheaply in Phase 2, and both phases print progress.
