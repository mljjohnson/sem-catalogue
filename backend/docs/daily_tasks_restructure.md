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
4. **Wire in the Google Ads landing-page pipeline** (SEM). The code already
   exists and runs manually today; it must become a daily SEM-discovery step so
   the Brand Coverage report stays fresh and Ads-only landing pages get
   catalogued. See "Google Ads landing-page integration" below.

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

### PHASE A (REF) — PRODUCT CATALOGUE REFRESH
- **A0. Product Catalogue refresh** — pull active products + brands (and their
  affiliate network / publisher / representative URL) from the Product Catalogue
  GraphQL API and upsert into `prodcat_lookup` + `products`. Reference data, not
  page discovery: it's the product→brand→affiliate-network map the **Brand
  Coverage report** joins on (see #4b) and the source of product/brand names used
  in cataloguing. Independent of the page flows — can run first. **Already
  implemented** (`scripts/refresh_prodcat.py`), needs wiring + a refactor to an
  importable entry point (see #4c).

### PHASE A (SEM) — GOOGLE ADS LANDING-PAGE DISCOVERY
Two new SEM-side steps. **Both are already implemented and run manually today**
(see entry points below); the work is to wire them into the orchestrator with
kill-switch checks. They run in Phase A because A8 inserts uncatalogued rows
that **Phase B (B1) then catalogues in the same run**.

- **A7. Google Ads traffic sync** — pull `landing_page_view` traffic from the
  Google Ads API across all leaf accounts into `page_ads_traffic`, then
  recompute the derived `page_publish_status`. This is what feeds the
  **Brand Coverage report** (`/reports/brand-coverage`). External API call — the
  only daily task with a non-DB, non-BigQuery outbound dependency.
- **A8. Ads-page → inventory sync** — find landing pages with recent Ads traffic
  (`page_publish_status`) that are missing from `pages_sem_inventory` and insert
  them as **uncatalogued** rows (`catalogued=0, status_code=0`). B1 then picks
  them up. Publisher-host filtered (Forbes network only) by default.

### PHASE B — SEM CATALOGUING
- **B1. LLM cataloguing** — `process_uncatalogued()` (unchanged). Now also drains
  the rows A8 inserted.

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

### #4 — Google Ads landing-page integration (entry points, cadence, gotchas)

**What it does, end to end.** Google Ads campaigns send paid traffic to Forbes
landing pages. We pull that traffic per URL from the Ads API, aggregate it, and
use it to (a) power the Brand Coverage report and (b) discover SEM landing pages
that aren't yet in `pages_sem_inventory` so they get catalogued. It's a
**two-stage pipeline** — traffic ingest, then inventory sync.

**Tables written**
- `page_ads_traffic` — raw per-(url_normalized, customer_id, date) click rows.
  Idempotent upsert, so overlapping re-syncs are safe.
- `page_publish_status` — derived one-row-per-URL summary
  (`url_normalized, first_traffic_date, last_traffic_date, total_clicks`).
  Fully regenerated from `page_ads_traffic` each run. The Brand Coverage report
  reads this directly.
- `pages_sem_inventory` — stage 2 inserts uncatalogued rows here.

**Stage 1 — traffic ingest.** `app/services/google_ads_sync.py`, CLI wrapper
`scripts/sync_google_ads_backfill.py`.
- `sync_all(start, end, *, customer_ids=None, only_with_campaigns=True, max_workers=8)`
  → GAQL `landing_page_view` query across every leaf account in
  `accounts_map.json` (~225 accounts), upserts into `page_ads_traffic`. Returns
  per-account `SyncStats` (rows_fetched / rows_written / error).
- `recompute_publish_status()` → rebuilds `page_publish_status`. Returns rows
  upserted.
- Credentials: env/SM keys (`DEVELOPER_TOKEN`, `CLIENT_ID`, `CLIENT_SECRET`,
  `REFRESH_TOKEN`, `LOGIN_CUSTOMER_ID`, `USE_PROTO_PLUS`) →
  `get_google_ads_client()` / `load_from_dict`; falls back to `google-ads.yaml`
  locally. Taskdefs inject from daily-task SM secrets. Needs egress to
  `googleads.googleapis.com`.
- `DEFAULT_BACKFILL_START = 2025-09-01`.
- CLI: `--start/--end`, `--days N` (last N days), `--customer-id` (repeatable),
  `--status-only` (skip API, just rebuild the derived table),
  `--all-leaf-accounts`, `--workers`.
- **Daily cadence:** `--days 3` (small overlap window; upsert makes it
  idempotent). Equivalent programmatic call:
  ```python
  from datetime import date, timedelta
  from app.services.google_ads_sync import sync_all, recompute_publish_status
  end = date.today(); start = end - timedelta(days=2)
  sync_all(start=start, end=end)          # writes page_ads_traffic
  n = recompute_publish_status()          # rebuilds page_publish_status
  ```

**Stage 2 — inventory sync.** `scripts/daily_tasks/sync_ads_pages_to_inventory.py`.
- `find_missing_ads_pages(days=30, *, include_external=False)` → `page_publish_status`
  rows with `last_traffic_date >= today-days`, anti-joined against every
  canonical URL already in `pages_sem_inventory` (the anti-join unions stored
  `url_normalized` with a fresh Python re-normalization of every distinct
  inventory URL, so rows with a NULL `url_normalized` still count as known).
- `insert_missing_pages(missing, *, dry_run=False)` → inserts uncatalogued rows
  (`catalogued=0, status_code=0`, `url=canonical_url=url_normalized`,
  `brand_list='[]'`, `product_list='[]'`, `vertical` best-effort). Allocates
  `unified_NNNNNN` page_ids.
- CLI: `--days 30`, `--limit`, `--dry-run`, `--catalogue` (chains
  `process_uncatalogued` — i.e. does B1 itself), `--concurrency`,
  `--include-external`. In the orchestrator, **do not** pass `--catalogue`; let
  Phase B (B1) drain the rows so the kill-switch and concurrency stay centralised.
- **Publisher filter:** only `KNOWN_PUBLISHER_HOSTS` (forbes.com, forbeshealth.com,
  expertise.com, dollargeek.com, usatoday.com) are ingested by default. The Ads
  `landing_page_view` data also contains **external advertiser destination URLs**
  (e.g. carshieldplans.com, offers.selecthomewarranty.com) which are NOT Forbes
  SEM pages and must not be catalogued. `include_external=True` overrides this —
  don't set it in the cron.

**Gotchas for the implementer**
- **Long-running + must block.** Stage 1 hits ~225 accounts and takes minutes to
  tens of minutes. Run it as a **blocking** orchestrator step (like
  `process_uncatalogued`), never a fire-and-forget background thread — a detached
  thread gets reaped and silently truncates the sync.
- **errno 1213 / 1205 during upsert are benign.** MySQL deadlock / lock-wait
  retried with backoff inside the sync — not credential or connectivity errors.
- **SDK logging is noisy.** The Google Ads SDK adds its own root log handler on
  import and a gRPC interceptor that logs every request; the CLI mutes them
  (`logging.getLogger("google.ads.googleads.client").setLevel(ERROR)` +
  `basicConfig(force=True)`). Reproduce that in the orchestrator or logs flood.
- **Packaging.** The `google-ads` SDK must be in the deployed image's
  requirements (locally it lives in `backend/.venv`, which — unlike the app's
  root venv — is the one that has it). Verify it's in `requirements.txt` used by
  the daily-tasks Dockerfile.
- **Ordering.** A7 → A8 → (Phase B) B1. A8 depends on A7 having refreshed
  `page_publish_status`; B1 depends on A8 having inserted the rows.
- **Idempotent.** Re-running A8 after a successful insert reports 0 missing.
- **Kill switch.** Honour `daily_tasks_control` between A7 and A8 (and rely on
  B1's existing checks for the catalogue step) like the other tasks.

### #4b — Brand Coverage report integration (it's live-computed, not built)

**There is no "generate the report" job to add.** The Brand Coverage report
(`app/api/brand_coverage.py::_run_brand_coverage`) is computed **live from the
DB on each request**, behind a 10-minute in-memory cache
(`_CACHE`, `_CACHE_TTL_SECONDS = 600`). No materialized table, no CSV artifact,
no nightly build. "Integrating it into the daily tasks" therefore means one
thing: **keep its data inputs fresh daily.** Those inputs are:

| Input | Feeds | Refreshed by | Status |
|---|---|---|---|
| `page_publish_status` | ads traffic dates → `effective_start/end`, `sem_active` (the report is filtered on `sem_active`) | **A7 (Google Ads sync)** | the missing daily dependency — was ~3wk stale, the reason this work exists |
| `pages_sem_inventory` brand/page rows | which brands appear on which pages | A1 Airtable sync + B1 cataloguing | already daily |
| `prodcat_lookup` (DB table) | product→brand→affiliate-network + publisher mapping | **A0 (Product Catalogue refresh)** | now a daily step — see #4c |

**Why BigQuery sessions cannot replace A7 here.** `page_publish_status` is built
from Google Ads `landing_page_view` — i.e. *paid SEM* traffic and its date
window. `sem_active` and the report's start/end dates mean "is Forbes running a
**paid** campaign to this page, and when". BigQuery sessions is total/all-channel
visits and answers a different question; it is **not** a substitute. Do not rip
out A7 thinking BQ covers it.

**`prodcat_lookup` caveat.** `_fetch_affiliate_lookup` reads the `prodcat_lookup`
DB table first and only falls back to `data/exports/prodcat_affiliate_lookup.csv`
when the table is empty/missing (a **dev** convenience). In prod the report is
only as current as that table — so it must be refreshed daily too. That's what
**A0 (#4c)** does. If A0 doesn't run, brand→affiliate-network attribution in the
report goes stale even when A7 is fresh.

**Cache caveat (don't add a pointless warm step).** `_CACHE` is per-process, in
the FastAPI **web** service. The daily-tasks cron is a **separate** process, so
calling `_run_brand_coverage(force_refresh=True)` from the cron warms a cache
that dies with the cron — it does nothing for web requests. If an instant
first-load after the nightly refresh matters, warm it with an HTTP call against
the live service: `GET /reports/brand-coverage?force_refresh=true`. Otherwise
skip it — the report self-refreshes within 10 min of any underlying data change.

**Net:** the report needs no new orchestrator step of its own. Making A7 a daily
task (and confirming `prodcat_lookup` is refreshed) is the whole integration.

### #4c — Product Catalogue refresh (A0) — entry points, cadence, gotchas

**What it does.** `scripts/refresh_prodcat.py` pulls the live product catalogue
from the Product Catalogue **GraphQL API** and upserts two tables:
- `prodcat_lookup` (product_id PK; brand_id, brand_name, publisher,
  affiliate_network, url_type, url, tid_prefix) — the report's attribution map.
- `products` (item_id == product_id; product_name, brand_name, brand_id,
  updated_at) — product/brand names used elsewhere.

Both upserts are `ON DUPLICATE KEY UPDATE`, so re-runs are idempotent.

**Two passes:**
- **Pass A** (cheap, ~1 call per subvertical): `activeProductsSearch` +
  `activeBrandsSearch` → product IDs, brand IDs, names.
- **Pass B** (expensive, 1 call per product, threaded `--workers`, default 8):
  per-product `urls{ affiliate, publisherIdentifier, ... }` → affiliate network +
  publisher + representative URL. **The report's network attribution depends on
  Pass B**, so run with it ON. `--no-affiliate` skips it (IDs + names only) —
  don't use that in the daily job.

**Credentials / endpoint.** `PROD_CAT_API_KEY` (fallback `PROD_CAT`) in the
deploy env; egress to the Product Catalogue **production** GraphQL endpoint.
Defaults to production; `--staging` flips the endpoint.

**CLI:** `--vertical`, `--staging`, `--no-affiliate`, `--dry-run`,
`--workers N`, `--limit-products N`.

**Gotchas for the implementer**
- **No importable entry point yet.** All logic lives in `main()` (unlike
  `refresh_brands.py`, which exposes `run_brand_refresh()`). To wire A0 into the
  orchestrator cleanly, refactor `main()` into a `run_prodcat_refresh(*, staging=False,
  affiliate=True, workers=8) -> dict` that returns a JSON-able stats dict for
  `task_log`, and keep `main()` a thin wrapper — mirroring the `run_brand_refresh`
  pattern the doc already uses for C2. (Interim: shell out to
  `python -m scripts.refresh_prodcat`, but a real function is preferred.)
- **Long-running + must block.** Pass B threads one call per product over the
  whole catalogue. Run it as a blocking step like A7 / `process_uncatalogued`,
  not a detached background thread.
- **Independent ordering.** A0 doesn't depend on A7/A8 and they don't depend on
  it — but the Brand Coverage report needs BOTH A0 (`prodcat_lookup`) and A7
  (`page_publish_status`). Run A0 early in Phase A; it just has to finish before
  anyone consumes the report.
- **Kill switch.** Honour `daily_tasks_control` before A0 like the other steps.
- **Relation to C2 brand-refresh.** A0 (product catalogue → `prodcat_lookup`/
  `products`) is distinct from C2 (`refresh_brands.py`, which normalises
  `brand==product` strings into `brand_overrides`). Both touch brand data but
  they're different sources and tables — keep them separate.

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
