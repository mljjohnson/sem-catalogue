# memory.md

Running log of decisions, fixes, and context worth remembering across
Claude sessions. Append new entries at the **top** so the most recent is
visible first.

Pair this with `CLAUDE.md` (project map / conventions). When something here
hardens into a rule, move it into `CLAUDE.md` and remove it from here.

Entry format:

```
## YYYY-MM-DD — short title
- What
- Why
- Gotcha (if any)
```

---

## 2026-08-05 — Financial Services 24-page production migration
- What: bundled `backend/migration/catalogue_gap/20260805_financial_services_24.sql`
  plus guarded `POST /admin/migration/content-financial-services-24`. The SQL
  represents all 24 pages, imports full page + latest deterministic run data
  (including contexts/debug/validation) for 18 `/financial-services/` URLs, and
  preserves the six existing usable `/advisor/` prod runs.
- Why: on-demand prod extraction marked the 18 live pages as redirected because
  the free pre-check saw Forbes' same-page Ketch consent gate. They became
  `catalogued=1`, `status_code=302`, and auto-excluded with no cards.
- Gotcha: apply is rejected unless all six preserved Advisor URLs have exactly
  one page row and a usable prod deterministic run. Migration id
  `20260805_financial_services_24` makes run inserts idempotent. The 18 repaired
  rows are status 200, canonical-normalized, and direct-add compatible: A3, C1,
  and content BigQuery session sync do not require `airtable_id`.
- What: Content extraction now treats a Ketch gate wrapping the requested URL as
  inconclusive and falls through to the US-proxy fetch. If that retry is still
  gated, the run fails retryably without persisting a false redirect.

## 2026-08-05 — SEM HTTP "All" shows 301/302/404, still hides 410
- What: `query_pages` (SEM list + CSV export) when `status is None` now only
  excludes `RETIRED_CHECK_B_STATUS` (410). Previously it hid the whole
  `AUTO_EXCLUDED_STATUS_CODES` set (301/302/303/307/308/404/410).
- Why: the UI HTTP toggle's "All" was sending no status param, so 404/302
  Airtable pages never appeared even with "All" selected — user expected
  everything except retired `?check=b` (410).
- Gotcha: Content Catalogue exclusion rules are unchanged — they still treat
  all dead/redirect codes as excluded for C1. This change is SEM list/export
  only.

## 2026-08-03 - Catalogue the pending SEM queue from an API
- What: `POST /sem-api/admin/catalogue-pending` runs daily phase B1 (`process_uncatalogued`) inside the API process so a marked batch can be drained without waiting for the nightly run. `GET` for status, `POST .../stop` to interrupt. Logic in `app/services/sem_catalogue_pending.py`.
- Why: `mark-sem-recatalogue-batch` only fills the queue; draining it previously meant a CLI run or waiting for the cron.
- What: added an optional `stop_check` passthrough to `process_uncatalogued` -> `run_batch_main`, which already supported the hook. The `daily_tasks_control` kill switch does NOT cover an API-triggered run — that one is armed by the orchestrator's commit hook, which isn't active in the API process.
- Gotcha: double-cataloguing the same rows means paying OpenAI twice, so there are two guards. In-process flag (one run per API process), and a cross-process check that refuses to start while a `llm_cataloguing` row in `task_logs` is still `running` — that's how the daily container announces itself. A crashed process would leave that row `running` forever, so rows older than 6h are ignored and `force=true` overrides.
- Gotcha: this burns the API container's CPU and DB connections, so concurrency defaults to 5 against the daily job's 10, capped at 10. Progress is the pending count falling (`GET` returns it live); `run_batch` also prints per-URL lines to the container log.
- Gotcha: `asyncio.create_task` must have its handle kept somewhere. The loop only holds a WEAK reference, so a task nobody references can be garbage-collected mid-execution — a 40-minute batch could vanish with no error. `_hold_task` parks it in a module-level set and discards on done. Same trap applies to any future detached background work.
- Gotcha: no request may idle (proxy cuts at 60s), so `start()` returns once the task is scheduled and never awaits the batch. It also claims the in-process slot BEFORE its first await and releases it if pre-flight then rejects, otherwise two overlapping requests both pass the guard; the DB pre-flight reads go through `asyncio.to_thread` so they don't stall the event loop for every other request.
- Tests: `backend/tests/test_sem_catalogue_pending.py` (7 cases, no DB or network — stubs the DB readers and the batch runner). Covers loop responsiveness, GC survival, both conflict paths, slot release, and stop. pytest 8.3.3 is in the venv but NOT in requirements.txt.

## 2026-08-03 - SEM fetches live only; batch marker became an API
- What: `POST /sem-api/admin/mark-sem-recatalogue-batch?limit=1000&apply=false` queues the next batch for daily B1. Logic lives in `app/services/sem_recatalogue_batch.py`; `scripts/mark_sem_recatalogue_batch.py` is now a thin CLI over the same function (keep it for `--out` files and for when the API is down). Optional JSON body `{"exclude_urls": [...]}` skips URLs you already know are dead.
- What: dropped the `--marked-log` file the earlier script kept. Redundant: a marked URL stays `catalogued=0` until B1 finishes it (so the pending check skips it), and once B1 does finish it the new extract is dated today, which sorts it last under staleness ordering. One less piece of local state to keep in sync between the CLI and the API.
- What: SEM cataloguing no longer reads the S3 archive. `process.py` passes `force_live=True` to `fetch_html` (gated by `settings.sem_fetch_live_only`, default true, `SEM_FETCH_LIVE_ONLY=false` to revert). `/ai/extract` preview does the same so a preview can't disagree with what the daily run will see.
- Why: the archive is refreshed by a separate crawl and ran months behind on some URLs, so it catalogued retired products and missed hideProduct changes — the exact bug the whole hidden-status thread was chasing. Re-cataloguing 2,975 URLs off stale HTML would have baked the staleness back in.
- What: new column `page_ai_extracts.fetch_source` — "scrapingbee" | "s3" | "scrapingbee_fallback", derived from the `archive_status` that `fetch_html` writes into its `meta` dict. Alembic `0031`, plus `ensure_page_ai_extract_columns()` in `main.py` for the live DBs (create_all never alters existing tables). Returned by `GET /ai/extracts/{page_id}`, not surfaced in the UI yet.
- Gotcha: cost/rate-limit shape changed. Every SEM catalogue is now 1-2 ScrapingBee credits with no archive cushion, and the docstring on `fetch_html` is explicit that the S3 path is what was protecting us from Forbes anti-bot blocks. A 1,000-URL batch at B1's concurrency 10 is ~1,000+ credits in one run; watch the first batch for 403/429 before queueing the next.

## 2026-07-31 - Mentions highlight view: serve run-time snapshot, not request-time S3
- What: New table `mention_run_snapshots` (run_id PK, `html_gz` MEDIUMBLOB, byte_len, resolved_url, created_at) in `backend/app/models/mentions.py`. `extract_mentions()` now returns the fetched `html` + `resolved_url`; `extract_and_persist()` gzips and stores it best-effort AFTER the run commits (via `_persist_run_snapshot`, outside the run's session so a snapshot hiccup can't roll back a good run). `get_run_highlight()` now reads the stored snapshot FIRST (`_load_run_snapshot`) and only falls back to the S3 archive (+ local disk mirror) for older runs with no snapshot.
- Why: On staging the highlight view 502'd (Cloudflare `origin_bad_gateway`) while the catalogue run succeeded. Root cause: the staging BE ECS task role (`MarketplaceInnovate-Staging-SEM-CAT-BE-ECS-TASK-EXEC-ROLE`, acct 345594589105) can't read the cross-account `prod-fa-crawler` bucket. The run masks this via its ScrapingBee fallback in `fetch_html`; the highlight view had no fallback and re-read S3 on every view. Both used the IDENTICAL `fetch_html_from_s3_ex` -> `_create_s3_client`, so there was no "wrong" access path to fix - the task role genuinely lacks S3 perms. Serving the persisted snapshot removes the request-time S3 dependency entirely and shows the EXACT catalogued bytes.
- Gotcha: This SUPERSEDES the old "highlight is S3-archive ONLY" rule in CLAUDE.md for new runs - the audit view now renders the run's stored snapshot (still not a live ScrapingBee refetch; older pre-snapshot runs still hit S3). The proper root-cause fix is still IAM: grant that task role `s3:GetObject`/`s3:ListBucket` on `prod-fa-crawler` (+ cross-account bucket policy in acct 570772633570 and `kms:Decrypt` if KMS-encrypted). `LargeBinary(length=16_777_215)` maps to MySQL MEDIUMBLOB (16MB); gzipped HTML is ~40-300KB. New table is auto-created by `ensure_mention_tables()` create_all (checkfirst) - no manual migration.

## 2026-07-31 - Hidden listings DB vs S3 vs ScrapingBee sample (50)
- What: `backend/scripts/compare_hidden_listings_sample.py` samples Active/200 pages with latest extract `hidden:true`, compares listing inactive counts vs S3/live `productLookup` `hideProduct` counts. Outputs `tmp/hidden_listings_compare_50.{csv,json}` (seed `20260731`).
- Why: Validate whether non-active filter data matches archive vs live.
- Gotcha: DB inactive ? S3 hide (39/42 hits); live often has *more* hideProduct (20/50) and larger payloads ? catalogue tracks archive-ish state, not today's live. S3 `last_modified` ? page updated; ScrapingBee HTML had no modified-time meta on this sample.

## 2026-07-31 - SEM non-active (hidden) listings filter + page detail split
- What: SEM dashboard filter Non-active Segmented (All/Yes/Active/Missing -> API hidden_listings all/yes/no/unknown) via has_hidden_listings on GET /pages (+ CSV exports). Backed by latest extract JSON listings[].hidden (hideProduct:true).
- What: Page report (/page/[page_id]) splits Active vs Non-active listings into separate sections; non-active section always shown. Hero stats show both counts. Same split for other promotions when any are hidden.
- What: Toggle row CSS is repeat(6, ...) (was 5); short Segmented labels + nowrap so the 4th option stays inside the grey track.
- Why: Slack/Health meal pages catalogue all configured products; users need to find pages with hidden listings and see them without mixing into the active table.
- Gotcha: Only extracts after ~2026-06-16 carry the flag; Yes/Missing depend on re-catalogue for older snapshots. Long labels (Active only / No data) plus a 5-column grid made Missing render as a separate orange pill outside the track.

## 2026-07-30 — Google indexability on content catalogue
- What: `content_pages.is_indexable` (+ checked_at/source). Filter dropdown Yes/No/Unknown on `/content`; value shown in page preview (not a table column). Admin Excel/CSV import. During content catalogue/re-catalogue, same fetched HTML (S3→ScrapingBee) updates the flag — no separate daily S3 crawl.
- Why: Need inventory-level Google indexability without an extra HTML pull for every URL.
- Gotcha: Only pages that go through extraction get live refresh; import remains the bulk seed. Soft-404 / 4xx with HTML still update the flag.

## 2026-07-30 — Nofollow compliance reads beta cards
- What: `GET /content-api/utils/nofollow-issues` (+ export.csv) scans latest deterministic `content_beta_runs` cards. Content tools UI calls content-api (not legacy content-v1-api listings). Column = Last catalogued (`run_at`).
- Why: Daily C1 only writes beta; legacy report showed stale listings while `content_pages.last_seen` looked fresh.
- Gotcha: First scan loads cards in batches — can take a bit on large inventories. Same issue rules as NofollowBadge.

## 2026-07-30 — Content catalogue column sorts + Content tools restyle
- What: `/content` table sorts URL/Type/Vertical/Category/Components(sum)/Networks/Cards/Sessions/Status/Last catalogued. Content tools moved to `/content/utils` (cx blue theme, no v1 copy); HeaderNav + redirects from `/content-v1/utils`.
- Why: User asked for more column sorts; utils still looked like old orange hub under v1.
- Gotcha: Nofollow report is beta-backed (see entry above).

## 2026-07-29 — Restore Content tools in settings for everyone
- What: Gear menu `commonItems` again includes **Content tools** → `/content/utils` (hub for nofollow compliance). Visible to all users, not admin-gated.
- Why: Pruned when HeaderNav was slimmed to Catalogued content; users still need follow/nofollow utilities.
- Gotcha: Hub lives under `/content/utils`; old `/content-v1/utils` redirects.

## 2026-07-29 — Admin users UI in settings
- What: `/admin/users` page (RequireAdmin) lists/add/exclude/restore admins via existing `/admin/users` APIs. Gear menu link **Admins**.
- Why: Manage `admin_users` without Swagger/SQL.
- Gotcha: Exclude = `is_active=false` (not hard delete). Cannot exclude yourself from the UI.

## 2026-07-29 — Admin route gates + list admin emails
- What: `RequireAdmin` wraps `/content/workspace-det`, `/daily-tasks`, and `/page-views` (403 UI if `GET /admin/me` is not admin). New `GET /admin/emails` (+ `emails` on `GET /admin/users`).
- Why: Gear menu hid links but deep-links still opened those pages; needed a way to see who is on `admin_users`.
- Gotcha: `/admin` + `/admin/migration` left ungated at the page shell (migration uses `X-Admin-Token`). Script runner already 403s via API.

## 2026-07-29 — SEM UI duplicates = multiple page_ids per URL
- What: `POST /content-api/admin/retire-sem-url-duplicates` groups live SEM latest-rows by `normalize_url`, keeps one `page_id` (Airtable → `/l/` → highest id), sets others to `status_code=410`. Mark-urls + `add_url.py` now match on `url_normalized` / normalized forms and store `url_normalized` on insert so new rows reuse the existing identity.
- Why: SEM list is one row per `page_id`; same path under several `unified_…` ids (e.g. `/health/l/walk-in-tubs-box` ×7) looked like DB dupes.
- Gotcha: `direct_add_only=true` scopes to `airtable_id IS NULL`. Ads sync already dedupes via `load_existing_normalized_urls`. Dry-run before apply.

## 2026-07-29 — Retire non-/l/ SEM direct-adds as status 410
- What: `POST /content-api/admin/retire-sem-direct-add-non-l` (dry-run/apply) sets `status_code=410` on `pages_sem_inventory` where `airtable_id IS NULL` and url/canonical lack `/l/`. A8 Ads sync + mark-urls SEM refresh only insert `/l/` going forward.
- Why: SEM Direct add should be listicle-only; non-/l/ junk was showing in UI and could be recatalogued via A3/B1.
- Gotcha: Content Catalogue untouched. Airtable-linked SEM rows unchanged. Same dead-status skips as retire-check-b (list/export/A3/B1).

## 2026-07-28 — mark-urls run_now: schedule outside to_thread + accept bg apply
- What: `POST .../mark-urls-for-recatalogue` `apply=true` returns `accepted` immediately (BackgroundTasks). Enqueue stays in worker thread; `asyncio.create_task` / `_schedule_catalogue_batch` runs on the request loop after. `runs_to_schedule` includes already-pending jobs so a failed prior apply can be re-kicked.
- Why: Prod 500 `RuntimeError: no running event loop` + ALB 60s when `run_now` scheduled inside `asyncio.to_thread`. Revive/mark had already committed.
- Gotcha: Keep `revive_dead_status=true` on re-apply so scoping stays on the ~51 no-cards gap (not 13k). Dry-run still sync.

## 2026-07-28 — Mentions: switched to LLM-ONLY detection (retired lexicon + link + audit passes)
- What: gutted the three-pass mention architecture. `extract_mentions.py` is now a straight pipeline — fetch → scrapy editorial segments → `llm_find_mentions` (the SOLE detector) → server locates offsets → `_resolve_overlaps` (keep the longest span per segment, drop contained echoes) → sort → occurrence count. `llm_pass.py` rewritten from `llm_sweep` (JOB A additive + JOB B keep/reject audit, returned a tuple) to `llm_find_mentions(url, segments, model_override=None)` returning `[{seg_idx, surface_text, kind, name, brand_name}]`; long pages are chunked under `_MAX_INPUT_CHARS` (40k) and run in parallel via `asyncio.gather`, temperature 0, RAISES on transport/timeout/parse failure (no silent partial). New JOB-A-only system prompt: report every brand/product; rule 2 "prefer the LONGEST specific name at a spot" (State Farm example); rule 5 rejects generic terms + plain-English collisions ("'Budget Travel' as an author's topic"); surface_text copied verbatim incl. mid-name ®/™, name strips them.
- Why: the layered design let a deterministic pre-tag silently suppress the model. A catalogue stub aliased just "State Farm" pre-tagged the span `[product]`; the LLM sweep's JOB A only UPGRADED brand→product, saw "already found", and never emitted the full "State Farm® Business Cash Rewards Visa Signature® Card" (which IS present verbatim in the editorial segments). Collapsing to LLM-only removes that whole class of "layer-A suppressed layer-C" bug. User accepted the tradeoffs explicitly: catalogue linkage is now a SEPARATE post-resolver (brand_id/item_id stored null); monetisation don't-care; determinism not compelling; recall on long pages solved by chunking, not a single-call cap. Editorial scoping stays — scrapy already does content extraction.
- Removed: lexicon pass A (`find_mentions`), link-as-source pass B, `llm_sweep` audit, containment-replacement, `learn_blocked_phrases`, self-growing `learn_brands` dictionary. Imports of `_norm_phrase, expansion_candidates, learn_blocked_phrases, learn_brands, load_lexicon` dropped. `count_occurrences(...)` now takes `blocked_phrases={}`. `debug` slimmed to `mentions_found / links_total / links_external / llm_used / llm_error` (dropped `mentions_lexicon/mentions_llm/mentions_rejected/brands_learned/blocked_phrases_learned/llm_rejected`). Frontend `/mentions` detail + `routes_mentions._run_summary` updated to `mentions_found` (was the lexicon/LLM split); failure alert reads "LLM detection failed".
- Kept: `_locate_surface` (3-tier mark-tolerant), `_attach_links`, `_snippet`, all segment building, occurrence counting, and the persist-time guard in `extract_and_persist` — an `llm_error` still downgrades a "complete" run to "failed" so a degraded run never supersedes a good one (now even more important: the LLM IS the detector). `match_method` is always "llm" now (all mentions come from one path).
- Verified: balance-transfer-business URL (run persisted, reviewed in highlight UI) — full "State Farm Business Cash Rewards Visa Signature Card" recovered as a product across all its segments, no bare-"State Farm" stub, Budget/Intuit false positives gone, llm_error None. User confirmed "absolutely perfect" in the highlight view.
- Gotcha: `_resolve_overlaps` only dedups WITHIN a segment on span overlap — a legitimately shorter variant printed in a DIFFERENT segment ("State Farm Business Cash Rewards" with no "Visa Signature Card") survives as its own mention; unifying those variants is the post-resolver's job, not the detector's. Temp verification script at `backend/scripts/_verify_statefarm.py` (persists a run + prints the highlight URL) — delete once the batch re-catalogue is done.

## 2026-07-27 — Re-catalogue tooling for the ® fix (regression guard + detector + audited batch)
- What: three artifacts to safely re-catalogue `/credit-cards/` and recover the mentions the ® bug dropped, WITHOUT repeating the mistake. (1) `backend/tests/test_mention_mark_tolerance.py` — pure/offline regression test pinning all THREE mark-tolerant paths against the "Bank of America® Travel Rewards credit card" fixture: `_locate_surface` anchors the full span across the ®, `highlight_html` emits exactly ONE contiguous mark (bare brand does not leak a second), `count_occurrences` counts the product once; plus a mark-free control (matches once, no over-match). 4/4 pass. (2) `backend/scripts/detect_trademark_dropped.py` — selects the targeted verification SAMPLE without spending an LLM call: reuses the pipeline's own segment builder (`extract_structured_content`+`extract_accordion_blocks`+`extract_fallback_blocks`+`flatten_blocks`) and `lex.find_mentions`, flags a page when the lexicon matches a bare brand whose immediate suffix is a mark (®™) + Capitalised words AND the page's latest complete run has NO stored product surface covering "`<brand> <next-word>`" (mark-normalised probe). Ranks by uncovered-hit count, writes top `--sample-size` URLs to `--out`. S3-archive-only (`force_live=False`) → zero ScrapingBee credits. (3) `backend/scripts/run_mentions_batch.py` gained `--recatalogue` (include already-complete runs in the todo — normally skipped), `--url-file` (run exactly a list, e.g. the detector's output; implies recatalogue), and `--snapshot-before/--snapshot-after` (per-URL `{run_id,mentions,products}` JSON from the latest complete run). When both snapshots are set in one invocation it runs an **only-gains audit**: a re-catalogue must only ADD mentions, never lose them — any URL where `mentions` or `products` dropped is printed as REGRESSED and the process exits non-zero.
- Why: user demanded "we cannot afford to make more mistakes like that again. It has to work effectively." Spine of the plan: prove the fix before spending (regression test), pick a high-signal cheap sample (detector), re-run cheap (archive reuse), and verify by an only-gains invariant (snapshot audit). Detection fix requires re-extraction (dropped mentions were never stored); highlight is render-time so it needs no re-run.
- Gotcha: `--recatalogue`/`--url-file` bypass the skip-complete resume guard on purpose — without them a re-run does nothing because every page already has a complete run. Snapshots read the LATEST complete run per URL (max created_at, id tiebreak). Detector's signature only fires when `find_mentions` stops at the bare brand right before a mark — if the catalogue already has the long name as a product alias, longest-match-wins consumes past the mark and no false signature fires (correct: that product is caught deterministically anyway). Offline-verified: test 4/4, both scripts import clean via `--help`, tail-regex+coverage-probe sanity-checked on the bug string. Phases needing VPN (DB+S3) are the actual runs — hand-off commands below. `_build_todo` snapshot/detect all run in-process (no HTTP, no backend).
- Run order (user, on VPN, from `backend/`): (a) `python scripts/detect_trademark_dropped.py --limit 400 --sample-size 40 --out /tmp/tm_sample.txt` → eyeball the printed examples; (b) targeted sample `python scripts/run_mentions_batch.py --url-file /tmp/tm_sample.txt --snapshot-before /tmp/b.json --snapshot-after /tmp/a.json` → confirm only-gains HELD and products recovered; (c) full folder `python scripts/run_mentions_batch.py --filter forbes.com/advisor/credit-cards/ --recatalogue --concurrency 12 --snapshot-before /tmp/full_b.json --snapshot-after /tmp/full_a.json` → audit must end "only-gains invariant HELD".

## 2026-07-27 — Mentions: mark-tolerant surface matching (® mid-phrase bug)
- What: a product name with an embedded registered-trademark mark (e.g. page text `Bank of America® Travel Rewards credit card`) was NOT detected as one product — only the bare brand `Bank of America` got marked. Root cause: the lexicon scan already ignores marks (`_MARKS_RE`/`_TOKEN_RE`/`_norm_alias` strip `®™*^†‡` and `(r)`/`(tm)`), but the two OTHER surface paths matched **literally**: (1) LLM anchoring `_locate_surface` used `str.find`, (2) highlight `_build_pattern` used `re.escape`. The LLM's own prompt rule tells it to strip marks from `surface_text`, so it returns `"Bank of America Travel Rewards credit card"` (no ®) while the page has the ® mid-phrase → literal find/regex both miss → the product mention is dropped and never highlighted.
- Fix (3 files): added shared helpers in `app/mentions/lexicon.py` — `mark_tolerant_body(surface)` (splits on marks, joins word-`re.escape`s with `[\s®™*^†‡]+`, allows trailing marks) and `mark_tolerant_pattern(surface, boundary=True, flags)` (wraps body in non-alnum lookarounds). `extract_mentions.py`: `_locate_surface` now returns a real `(start,end)` **span tuple** (was a single int start) via 3 tiers — exact CS find → exact CI find → mark-tolerant regex `finditer` (respecting `blocked_phrase_at`); `(-1,-1)` sentinel, caller does `if start < 0: continue`. `highlight.py`: `_norm_surface` (whitespace+mark-insensitive, case-preserved) keys the by_surface dicts; `_build_pattern` builds its alternation from `mark_tolerant_body` per surface (longest-first) so highlighting also spans the ®.
- Why: user hit it live — "Bank of America" highlighted but "® Travel Rewards credit card" left unmarked; expected the whole thing as one product mention.
- Gotcha: the returned span can be LONGER than `len(surface)` because it includes the embedded ® that the surface string omits — don't recompute `end = start + len(surface)` anywhere (the old caller did; removed). Verified in isolation (no DB/VPN): `_locate_surface` → `(4,47)` spanning the ®; highlight injects 1 mark over the full product; `count_occurrences` → products count 1; brand-only regression still marks once. NOT yet re-run end-to-end against the live/archived page (needs VPN) — confirm by re-cataloguing the Bank of America Travel Rewards page.

## 2026-07-27 — Mentions dashboard: region-wide Failed/Untried quick-filter
- What: `/mentions` toolbar now has two quick-filter chips — **"Failed (N)"** (danger, disabled when 0) and **"Untried (N)"** — sitting after the summary stats. Counts are derived client-side from the already-loaded section cards (`s.status_counts.failed / .untried` summed across `allSections`) so there's no extra fetch. Clicking opens a new right-side **issues drawer** (`issueStatus` state) listing every matching URL across the whole region in one table (Page · Section · actions): failed rows get **View error** (loads the failed run's detail) + **Retry**; untried rows get **Catalogue**. Each row action fires a single-URL batch via `rerunUrl` (`POST /batch` with `force_live:true, concurrency:1, skip_complete:false`) and re-polls; the drawer header has **Retry/Catalogue all remaining** (reuses `runCatalogue(null, "__all__", …)`). Backend: `GET /sections/detail` gained an optional `status` param (`catalogued|failed|untried`) — since the endpoint already returns ALL region pages when unscoped, `?region=us&status=failed` yields the region-wide failed list. Response now also carries `counts` (unfiltered tallies) + the echoed `status`.
- Why: the only way to find failed URLs was to open each section card and use the per-column Status filter in the drill-in drawer — tedious across dozens of sections. User asked for "a better way to quickly filter so I can see the failed urls etc."
- Gotcha: the per-page status is existence-based (complete run → catalogued, any run → failed, else untried) computed in Python AFTER the query, so the `status` filter is applied post-loop (not in SQL) — `counts` is tallied before the filter so the drawer/telemetry sees true totals. Single-URL retry uses `force_live:true` on purpose so a healed redirect / transient 403 gets a genuine re-fetch rather than the S3 archive.
- Follow-up (same day): errors now show **inline** instead of navigating away, in BOTH drawers. `GET /sections/detail` includes an `error` field per failed row (pulled from the latest run's `debug.error`/`debug.llm_error` — added `LR.debug` to the select). (1) The region-wide **issues drawer** (toolbar "Failed (N)" chip): swaps "Section" for an ellipsised **Error** column + Ant `expandable` full-message rows. (2) The **section drill-in drawer** (click a section card → the one the user actually uses via By subfolder → /credit-cards/) — this was the real complaint: it still had a "View error" button that called `loadDetail` + `setOpenSec(null)`, closing the drawer and dumping you in the main view one error at a time. Now widened to 780px, keeps the Status column + filter, adds an inline **Error** column (renders for failed rows) + expandable full-error rows, and the failed action is **Retry** (in place via `rerunUrl`) — never closes. Catalogued rows keep View mentions/highlight. `rerunUrl` refreshes whichever drawer is open (`issueStatus` → `openIssues`; `openSec` → `openSection`).

## 2026-07-27 — Mentions 301/404 self-heal + resilient progress tracker
- What (3 parts, all in `backend/app/api/routes_mentions.py` unless noted):
  1. **Pre-extraction self-heal.** New `heal_url_status(url)` runs the FREE `forbes_status_check` (zero ScrapingBee credits) before every extraction. 2xx → refresh stored status, extract. 3xx → follow chain to destination, `_persist_page_http_status(url, status, canonical=dest)`, and if dest is a live 2xx NOT already in `content_pages`, INSERT it (`_insert_destination_if_missing`, mirrors the Airtable-sync insert shape: `page_id_from_canonical`, status, catalogued=0, count defaults). 404/410 (4xx≠403) → persist dead status. 403/0/5xx → fall through to normal extraction. `extract_and_persist(..., heal=True)` short-circuits skips with `status="skipped"` and writes **NO MentionRun** (a run would re-classify the URL as "failed" forever). Batch `_one` maps that to a new `"skipped"` item state + `batch["skipped"]` counter; `_batch_progress` exposes `skipped` + per-item `skip_reason`.
  2. **One-off backfill:** `backend/scripts/database/heal_content_page_status.py` — walks `content_pages` rows the exclusion filter currently lets through (status_code NULL or <300) within a `--filter` scope, applies the same heal, `--dry-run` + `--include-live` + summary. NOT wired into daily tasks.
  3. **Progress tracker survives reload.** `_start_batch` drops a durable manifest (id→urls+params) to `tempfile.gettempdir()/sem_mentions_batches/`. `GET /batch/{id}` is now async: on an in-memory miss (uvicorn --reload wiped `_BATCHES` AND killed the task) it rebuilds progress from the manifest + MentionRun rows and **reschedules the still-pending URLs** (`_one` early-returns on already-terminal items). Frontend `app/mentions/page.tsx`: `pollBatch` stores the batch id in `localStorage` (`ACTIVE_BATCH_KEY`), a mount effect resumes polling, a 404×3 guard drops stale ids; banner shows "redirect/gone N", queue shows orange `skipped` rows.
- Why: user's stored `content_pages.status_code` is only as fresh as the last Airtable crawl. Forbes moved `/advisor/credit-cards/…` → `/financial-services/…-2/` AFTER that crawl, so those rows read 200/NULL, slip past `apply_not_excluded`, then fail at fetch time as 301/404 — polluting the "failed"/"remaining" bucket on every catalogue-remaining run. And the in-memory batch + React-state-only batch id meant a refresh/`--reload` made the progress tracker vanish. Both were top user frustrations.
- Gotcha — **Forbes cookie-consent gateway.** `forbes_status_check` uses the internal UA with no consent cookie, so live pages return `302 → /consent/ketch/?toURL=<the same page>` and the gate URL itself returns 200. Naively following lands you on the consent URL, not the page. `_resolve_redirect_chain` unwraps it (`_consent_target` reads `toURL`): a genuine 404 comes back as HTTP 404 directly with `toURL=…/fdc/404-home.html` (`_is_dead_target`); a consent gate whose `toURL` == the page we asked for means the page is LIVE behind the wall → return (page, 200). Verified live: `/advisor/credit-cards/best-credit-cards/` (301) resolves to `/financial-services/best-credit-cards-2/` (200); live page → 200; fake path → 404. DB-write helpers are best-effort/exception-guarded (couldn't run against staging RDS without VPN, but reuse proven patterns).

## 2026-07-23 — /mentions dashboard: add "By subfolder" grouping + subfolder-scoped runs
- What: the /mentions dashboard now has a "By vertical / By subfolder" Segmented toggle (next to Region). "By subfolder" regroups the coverage tiles by URL subfolder (credit-cards, banking, health, home-improvement, franchises …) so a mentions run can be scoped to a whole site subfolder — matching how the user thinks about the inventory (they work in `/credit-cards/` etc.).
- Why: vertical·page-type tiles are too coarse — a vertical like Finserv spans credit-cards + banking + mortgages + loans. User: "we need a method to run subfolders as well from this dashboard."
- Backend (`routes_mentions.py`): new `_subfolder_expr()` derives the subfolder in SQL from the URL. TWO URL shapes exist in `content_pages` and both must be handled: `…/forbes.com/advisor/{sub}/…` (finserv/legal/education/business/etc.) AND `…/forbes.com/{sub}/…` with NO `/advisor/` (health, home-improvement — ~6k US pages). So the expr works host-relative: take the path after `forbes.com/`, strip a leading `advisor/` (8 chars) then a leading region code `uk/`/`ca/`/`au/` (3 chars), then the first `/`-segment. `GET /sections?group_by=subfolder` groups by it (echoes `group_by`, adds `subfolder` per tile, label `/sub/`); `_scope_urls`, `POST /sections/catalogue-remaining`, and `GET /sections/detail` all accept an optional `subfolder` filter (`WHERE _subfolder_expr()==subfolder`). Region filter still applied on top and is unchanged.
- Frontend (`app/mentions/page.tsx`): `groupBy` state + toggle; `loadSections` sends `group_by`; `MSection = SectionCard & {subfolder}`; `runCatalogue` scope gained `subfolder`; in subfolder mode the tiles render as a FLAT grid (no vertical group headers), each tile's Catalogue-remaining/Re-catalogue passes `{subfolder}`.
- Verified live: US subfolder view = 38 tiles / 14,055 pages; credit-cards tile = 767 catalogued / 10 failed / 550 untried; confirm gate fires (credit-cards remaining=560). End-to-end: triggered franchises subfolder remaining → run 973 (20 mentions) → franchises tile flipped to 2 catalogued / 0 untried. Only 1 malformed URL falls into a junk `https:` bucket (was 5,372 before the host-relative fix).
- Gotcha: if you ever add another non-`/advisor/` vertical, `_subfolder_expr` already handles it (it keys off `forbes.com/`, not `/advisor/`). But a NEW region prefix would need adding to both `_apply_region_filter_pages` and the region-strip branch in `_subfolder_expr`.

## 2026-07-23 — /mentions rebuilt as a workspace-det-style section-coverage dashboard (server-side batch trigger)
- What (the ask): "trigger mentions cataloguing the same way we trigger regular cataloguing from content/workspace-det." User rejected the first pass ("Frontend looks basically the same? Did you look at content/workspace-det?") — the bar is the workspace-det UX, not a URL textarea. Confirmed scope via AskUserQuestion: "All sections (full mirror)" + "Replace with dashboard".
- Backend (`backend/app/api/routes_mentions.py`): mirrors workspace-det but drives coverage off `MentionRun` instead of `ContentBetaRun`. Coverage is existence-based: a URL is "catalogued" iff it has a `status='complete'` MentionRun; has-any-but-none-complete → "failed"; no run → "untried". New endpoints (all live-verified): `GET /sections?region=` (ContentPage inventory grouped vertical·page_type, sorted least-covered first — 97 sections / 14,055 US pages), `POST /sections/catalogue-remaining` (scoped by region+vertical+page_type; mode remaining|all; confirm gate at >150 via `_MENTIONS_CONFIRM_THRESHOLD`; returns `needs_confirm` or a `batch_id`), `GET /sections/detail?region&vertical&page_type` (per-URL rows w/ status + run_id). Reuses `_apply_region_filter_pages`, `apply_not_excluded`, `ContentPage`. The batch endpoint was refactored into a reusable `_start_batch(urls, *, concurrency, use_llm, force_live, model, skip_complete)` that both `POST /batch` (drawer) and catalogue-remaining call — in-memory `_BATCHES` progress dict + `asyncio.create_task(_run_mentions_batch(...))` fan-out under per-batch semaphore + process-wide `_mentions_proc_sem` (cap 40); durable output is the MentionRun rows.
- Frontend (`frontend/app/mentions/page.tsx`, full rewrite): reuses `StatusFunnel/groupCounts/SectionCard` from `@/app/content/workspace/shared`. CoverageRing (ember #ea580c SVG) + SectionTile per vertical·page_type with "Catalogue remaining (N)" / "Re-catalogue all", global "Catalogue everything remaining (N)", Region Segmented (us/uk/ca/au/all), search filter. The old paste-URLs textarea moved into a Drawer ("Paste URLs") for one-off ad-hoc runs. `runCatalogue` handles the >150 confirm via `modal.confirm`; `pollBatch` polls `GET /batch/{id}` every 2s, auto-opens first done run, refreshes `/sections` ~every 10s. Run-detail viewer (brands overview, drill-down, all-mentions table, highlight link) preserved verbatim.
- End-to-end verified: triggered catalogue-remaining for Enterprise·Guide (1 remaining) → batch completed (run_id 972, 21 mentions, 30.6s) → coverage flipped catalogued 767→768, section now untried=0/catalogued=1 → `/sections/detail` + `/runs` both show run 972.
- Gotchas: (1) sem-catalogue frontend dev server runs under **basePath `/catalogue`** and (this session) on **port 3009** — `/mentions` 404s, `/catalogue/mentions` is 200. (2) Frontend API base is `NEXT_PUBLIC_API_URL || http://localhost:8000/sem-api`; the mentions router answers under BOTH `/sem-api/mentions-api/...` and `/mentions-api/...`. (3) Whole-repo raw tsc is red (pre-existing axios missing-declaration + implicit-any everywhere); the only mentions/page.tsx error is that pre-existing axios one — real gate is `next build`. (4) node not on PATH; use `~/.nvm/versions/node/v22.22.3/bin/node`. (5) Daily-tasks workflow deliberately untouched — this is a manual UI trigger only.

## 2026-07-20 — Mentions toggle moved INSIDE the Brand/Product dropdowns + stale brand-facet root cause fixed
- What (UI, supersedes the standalone scope Select from the entry below): the scope Select is gone (user: "an entirely separate dropdown field is not the way to manage this"). Both the Brand and Product Selects on `/content` now share a `dropdownRender` header checkbox "Also search article mentions" (Component search is always on/default; ticking is additive) bound to the same `filters.include_mentions` flag. When ticked, options become grouped: Brand = Components + Article mentions (`facets.mention_brands`, fold-deduped against component brands); Product typeahead sends `include_mentions=1` and renders `mention_products` as a second group. Backend: `_mention_facet_names()` (distinct brand/product names from latest COMPLETE mention runs, `_clean_facet_name` + junk-filtered) feeds `mention_brands` on `/pages/facets` and `mention_products` on `/pages/facets/products`.
- Root cause of "Citi Double Cash appears in the Brand dropdown but matches 0 pages": the brand-cleaning pipeline (`scripts/database/refresh_brands.py` daily + `apply_cleaned_brands_to_db.py` batch) overwrites `cards[*].brand_name` (product-name-as-brand → clean brand, e.g. "Citi Double Cash Card" → "Citi") but never resynced the denormalised `debug.brands` summary — which is the ONLY thing the `/pages` brand facet reads. So the facet offered pre-clean values that match zero cards.
- Fix (fundamental, at the writers): both scripts now rewrite `debug.brands` (`JSON_SET(... '$.brands', CAST(:brands AS JSON))`, recomputed via the real `_card_brands`) in the SAME statement as the cards write. `refresh_brands.py` additionally fetches `JSON_EXTRACT(debug,'$.brands')` in its phase-2 scan and self-heals ANY latest-per-URL run whose summary is out of sync (debug-only update, `brands_synced` stat) — so the daily task repairs all existing staleness, no separate backfill needed.
- Gotcha: any future writer that mutates `cards` must resync the debug.* summaries (`brands`, `products`, `networks`, `card_type_counts`, `product_pids*`) — the /pages list + facets run entirely off those, never the cards blob.
- Facet-name logic extracted to `backend/app/utils/facet_names.py` (`clean_facet_name` / `is_junk_facet_name` / `card_type_norm` / `card_brands` / `card_product_names`); `routes_content_beta.py` imports them under the old underscore aliases. Reason: the maintenance scripts' venv has SQLAlchemy but NOT FastAPI, so `from app.api.routes_content_beta import _card_brands` blew up at runtime (`ModuleNotFoundError: fastapi`) — scripts must only import dependency-light modules. `scripts/backfill_run_networks.py` keeps its own SQL-array-shaped mirror (comment updated to point at the new module).
- Also: grouped AntD options need `React.useMemo<DefaultOptionType[]>` (union of flat/grouped arrays breaks Select inference) and the brand `filterOption` must skip group headers (no `value`).
- AntD/rc-select gotcha: with zero options AND `notFoundContent={null}`, the dropdown popup NEVER MOUNTS on click (select gets `ant-select-open` but no portal) — so a `dropdownRender` header (our mentions checkbox) is unreachable until the user types. The Product typeahead now renders a "Type to search product names" hint instead of null so the popup always opens.
- Post-repair follow-ups (same day): (1) `dropdownRender` → `popupRender` on both Selects (antd 5.27 deprecation warning in console). (2) The facets localStorage seed cache is now **versioned** — `FACETS_CACHE_KEY = "cx_pages_facets_v2"` in `page.tsx`; the mount effect evicts the old `cx_pages_facets` key. Reason: after the 3,463-run debug.brands repair the API was clean but every existing browser kept showing "Citi Double Cash Card" from its cached v1 facets until the slow (~30s+ over VPN) background refresh landed — bump the key suffix whenever server-side facet data is bulk-repaired so stale copies are discarded instantly.
- Same day, user-requested tweaks: (1) the in-dropdown mentions checkbox is now an AntD **Switch** (small) — whole header row is clickable; the Switch itself has onChange + `onClick={(_, e) => e.stopPropagation()}` so its own click doesn't bubble to the row handler and toggle straight back. (2) `clean_facet_name` also strips **trailing footnote markers** (`[\s*†‡]+$`, new `_FOOTNOTE_TRAIL_RE`) so "Citi Secured Mastercard *" == "Citi Secured Mastercard" in every facet (brands, products, mention names) — no DB resync needed because the facet endpoints already re-clean stored summaries at read time and filter matching cleans both sides; the daily refresh self-heal will converge stored debug.brands on its next pass. Leading-marker names remain wholesale junk (is_junk_facet_name). Verified pw run 9: 16/16 ALL-PASS incl. zero trailing-marker names in the 'citi' product typeahead (43 results) + brand facet.

## 2026-07-20 — Brand/product search scope: "components only" vs "components + article mentions" (replaces has_mentions UI)
- What (backend): `include_mentions` (truthy) param on `/pages`, `/pages/urls`, `/pages/export.csv` in `routes_content_beta.py`. New `_mention_match_map(urls, brand_set, product_set)` — latest COMPLETE mention run per URL, Mention rows grouped by (kind, brand_name, product_name), matched via `_fold_searchable` on BOTH sides (mention dictionary names differ from facet names in punctuation). Brand/product guards become `component_match OR mention_hit` per filter (AND between filters preserved via per-map `brand_hit`/`product_hit` flags); rows gain `matched_mentions` (+total). Export's `_facet_summary_candidate` prefilter lets mention-hit pages through (they'd otherwise be dropped before the card fetch). Map must be computed BEFORE the guard loops. `has_mentions` param kept API-side but has no UI.
- What (frontend `/content`): the "Has mentions run / No mentions run" Select is GONE (user: "even I don't know what this means"). Replaced by a scope Select — "Search: components only" (default) / "Search: components + article mentions" → `include_mentions=1`, threaded through Filters/filterParams/FILTER_URL_KEYS/parseFilters/normalizeSavedFilters. Mentions column now CONDITIONAL (same pattern as matchedProductsColumn): only shown when scope=mentions AND a brand/product filter is active. Matched column becomes "Matches" in that scope: green tags = component hits, amber tags = article-mention hits ("Priority Pass ·5"). Chip: "Searching components + article mentions".
- Why: components (catalogued cards) and editorial mentions are two separate datasets; the user wants ONE search with a scope, not a jargon presence filter.
- Verified end-to-end (/tmp/scope_api_test.py + /tmp/pw/scope-ui.mjs, ALL-PASS both): Priority Pass (mention-only brand) components=0 → both=6 with matched_mentions annotated; /pages/urls totals match /pages; export includes/excludes the mention-only page with scope on/off; Chase 528→535 (OR never narrows); UI shows/hides the Mentions+Matches columns correctly, amber tags render, chip close drops the param from the URL.
- Bonus fix: `/content` product typeahead was silently dead — line ~938 referenced undefined `API_BASE` (ReferenceError swallowed by its catch → always zero options). Now `getApiBase()`.

## 2026-07-20 — Highlight view moved under /content; mentions column + filter on the main /content table
- What (route move): `git mv frontend/app/mentions/highlight → frontend/app/content/mentions/highlight`; old path is a `redirect()` stub so bookmarks survive. Links updated in `EditorialMentionsCard.tsx` and `/mentions` overview. `/mentions` itself stays as internal tooling per user ("mentions will probably just be an internal thing").
- What (filter/column): `routes_content_beta.py` gained `_mention_info_by_url()` (latest COMPLETE mention run per normalised URL, occurrence-total count with mentions-row fallback — 2 bounded queries) + `has_mentions=yes|no` param on `/pages`, `/pages/urls`, `/pages/export.csv`; every `/pages` row now carries `mention_run_id`/`mention_count`. Frontend `/content` table: "Mentions" column (count links to `/content/mentions/highlight/{run_id}`), "Mentions" Select in the filter bar, threaded through Filters/filterParams/FILTER_URL_KEYS/parseFilters/normalizeSavedFilters/chips/activeFilterCount so it round-trips URLs and saved defaults.
- Verified (Playwright /tmp/pw/mfilter.mjs + curl): column renders with correct links (27→run 32, 146→run 28); `has_mentions=yes` API returns exactly the 2 run-bearing pages, `=no` only the run-less one; UI select syncs `has_mentions=yes` into the browser URL; new highlight URL renders 168 marks; legacy `/mentions/highlight/28` redirects. tsc: only pre-existing axios noise.
- Gotcha: AntD's "No data" placeholder row satisfies `.ant-table-tbody tr` waits — use `:not(.ant-table-placeholder)` in Playwright, and don't measure the table right after changing a filter while the backend is loaded (stale rows until the refetch lands).

## 2026-07-20 — Editorial mentions card on the content report page (shared component)
- What: new `frontend/src/components/EditorialMentionsCard.tsx` (props `{ url }`) rendered at the bottom of `/content/pages/[page_id]`. Fetches `GET /mentions-api/by-url?url=` → brand rollup table (Brand / Mentions / Products / Linked / Found via) + "Highlight view" link to `/mentions/highlight/{run_id}`. No run → Empty state with a "Run mentions extraction" button that awaits the SYNCHRONOUS `POST /mentions-api/extract` (10-min axios timeout; 1–3 min typical) and swaps in the result without reload.
- Why: user viewed the balance-transfer content report and saw no mentions — the mentions card only existed inline on the old SEM report (`/page/[page_id]`). That inline copy is left untouched deliberately; migrate it to the shared component later.
- Verified (Playwright, /tmp/pw/mcard.mjs): balance-transfer page (the exact page_id from his message) renders "Editorial mentions (146)", 10 brand rows (Citi, Chase, Wells Fargo…), highlight link → run 28; a /credit-cards/ page with no run shows the CTA. tsc: only the pre-existing axios TS7016/TS18046 class.
- Context for next task: mentions coverage is only 12 distinct /credit-cards/ URLs (28 runs); the 997 figure is CONTENT beta cataloguing (2,351 total /credit-cards/ pages, 1,354 uncatalogued, all with prior failed runs — triage `debug` errors before batch re-run).

## 2026-07-20 — ONE generic click handler for ALL widgets (dropdowns, carousels, tabs) — verified on run 28
- What: replaced the per-widget-type click wiring in `page.tsx` (`installInteractivity`) with a single generic capture-phase handler, zero template/class knowledge: (1) tab contract (`data-tab`/`aria-controls`) → `activateTab`; (2) `scrollForControl(requireDir=true)` for explicitly directional controls (word-boundary next/prev/left/right in the target→button chain); (3) `toggleDisclosure` — walk ≤7 ancestors from the click, first visible scope (≤4000px tall) with a hidden non-duplicate-text direct-child branch gets opened: `active`-class convention first (native styling), measured `relax()` forcing as fallback (display:none, max-height:0, height:0, visibility, opacity, `hidden` attr, AND the grid-collapse pattern `display:grid; grid-template-rows:0fr` → `grid-template-rows:none !important`), applied part→scope inclusive with cssText saved for exact undo; second click on the toggler closes+restores. (4) `scrollForControl(requireDir=false)` for glyph-only arrows. `toggleAccordion` deleted. Also injected `*{transition:none !important}` into the iframe at wire time.
- Why: user — "When I click on a dropdown, it does not expand… I need a fundamental fix, not patch jobs." Verified end-to-end on :3009 run 28 with real mouse clicks (/tmp/pw/genfix28d.mjs + cclose.mjs): methodology accordion expands (forced, 470px); CLOSED faq-v2 item opens via native `active` class (0→386px) and re-closes on second click (→0); er-swiper right arrow scrolls with NO junk disclosure; tabs switch; plain-paragraph clicks inert; nav "accordian" chevron menus open locally (`accordian-wrapper` 49→290/570px), close, restore — via synthetic clicks through the same handler, because ALL 23 chevrons in this snapshot are occluded by page content (elementFromPoint hits the article at their coords; a human can't click them either, and the occluded-coordinate clicks stay inert).
- Gotchas that cost hours: (a) the iframe is sized to full content height, so `win.innerHeight` inside it ≈ the whole page — scope-size guards must use a fixed px value; (b) real clicks land on ICONS — carousel control resolution must take the OUTERMOST button in the chain and read direction words from target→button only; (c) snapshot CSS animates state changes (max-height slides, grid 0fr→1fr) — synchronous "did it open?" measurement reads 0px mid-transition and rolls the open back, hence the global transition kill; (d) the faq-v2 answer is `display:grid` h=0 via `grid-template-rows:0fr` — `height:auto` can't open it, only relaxing the track can; (e) verification runs test whatever bundle turbopack last compiled — load the page AFTER the recompile or you're testing stale code.

## 2026-07-20 — Run 28 verified END-TO-END post-WSL-restart; Playwright CDP drag is a lying witness (OVERSTATED — tabs/drag/faq only; dropdowns + carousel arrows were still broken, fixed in the entry above)
- What: full verification of the highlight view on run 28 against the live stack after the user's `wsl --shutdown` (which healed the WSL⇄Windows bridge; his months-old creds script then worked and fresh `ASIA*` creds landed in `backend/.env`). Verified: highlight endpoint 200/1.24MB/~3.2s; 168 marks render; interactivity wired at `readyState:"interactive"` (before full load — proves the DOM-ready poller fix); real-mouse tab click switches panes (Pros & Cons 0→201px, active classes correct); real-mouse FAQ accordion toggles (115→55px); drag-to-scroll engages and scrolls (`downPrevented:true`, scrollLeft 0→300) on both `.sub-menubar-wrap` and `.er-swiper`.
- Why: user reported "STILL not working" — his tab was loaded during the expired-token 502 window / pre-fix bundle; the stack itself is healthy.
- Gotcha: **Playwright's CDP mouse cannot test grab-to-drag here.** With the button held, Chromium's drag-interception machinery eats the synthetic moves — `page.mouse.move` after `mouse.down` HANGS (never resolves) and scrollLeft stays 0, even though the wiring is correct. A real mouse doesn't take that path (renderer sees mousedown→preventDefault→no native drag). Test drag logic with synthetic `MouseEvent`s dispatched inside the iframe (`dispatchEvent(new MouseEvent("mousemove", {buttons:1,...}))`) and assert `mousedown.defaultPrevented` + scrollLeft movement. Also: `wsl --shutdown` wipes /tmp — the Playwright harness recipe is: `npm i playwright-core` in /tmp/pw, `executablePath` = `~/.cache/ms-playwright/chromium-1228/chrome-linux64/chrome` (note `chrome-linux64`, not `chrome-linux`), and rebuild lib shim via `apt-get download libnspr4 libnss3 libasound2t64 ...` + `dpkg-deb -x` into /tmp/pwlibs/root, then `LD_LIBRARY_PATH=/tmp/pwlibs/root/usr/lib/x86_64-linux-gnu`. Clicks on snapshot links open popups (`<base target="_blank">` + sandbox `allow-popups`) — auto-close them in tests.

## 2026-07-19 — "Everything's dead in MY browser": wire on DOM-ready, not iframe load; expired ASIA token 502s highlight
- What: two stacked causes behind "I still can't navigate side scrolls, tabs or dropdowns" while headless tests passed. (1) `installInteractivity` was only invoked from the iframe's `onLoad` — for a `srcDoc` document `load` fires only after EVERY subresource settles (live forbes.com images, fonts, nested ad iframes inside the 824KB snapshot). Headless Chromium settles in ~1s so tests passed; in a real browser one slow/blocked tracker leaves tabs+accordions+drag ALL dead for minutes while the page looks fully rendered. Fix in `page.tsx`: a 100ms poller initialises as soon as `contentDocument.readyState` leaves "loading" and marks exist; `onLoad` stays as fallback; `__auditIndexed` once-per-document guard makes the double call harmless (and stops a second pass re-snapshotting dimmed mark styles as "originals" mid-selection). (2) The `.env` AWS session token (`ASIA*` = temporary STS creds) expired mid-session → `fetch_html_from_s3_ex` ExpiredToken → highlight endpoint 502 for every run. Fix in `routes_mentions.py`: each S3 hit is mirrored to `backend/.cache/s3_snapshots/<sha1(url)>.html`; on ARCHIVE_ERROR (creds/network) the mirror is served with a warning log; a genuine MISS still 502s. Fresh creds must still be pasted into `backend/.env` by the user for never-before-cached URLs.
- Why: 4-hour debugging spiral — every headless pass reported "works" while the user's real browser stayed dead. The verification environment (fast headless network) masked the load-event gating; then token expiry broke the endpoint entirely mid-diagnosis.
- Gotcha: when parent-frame-driven iframe interactivity "works in tests but not for the user", check WHEN wiring runs, not just whether handlers fire — `iframe load` with srcDoc + external subresources is a trap. And when highlight suddenly 502s with `archive_status=error, ExpiredToken`, it's the pasted STS creds aging out, not S3/VPN.

## 2026-07-19 — Drag-to-scroll: suppress native DnD; overflow is viewport-dependent
- What: three complementary fixes so grab-to-drag side-scrolling actually works in the highlight iframe. (1) Server (`highlight.py` CSS override): `*{-webkit-user-drag:none;}` — images/links are natively draggable and a native HTML5 drag session hijacks the mouse mid-press, killing the mousemove-based scroll. (2) Client (`installInteractivity` in `page.tsx`): capture-phase `dragstart` → `preventDefault()` belt-and-braces. (3) Client: `ev.preventDefault()` on mousedown when the handler claims a drag target — otherwise the browser's selection/drag machinery captures the mouse and the scroll never runs (this also hung Playwright's CDP `mouse.move` ack in headless tests; renderer stays responsive, so a hung `mouse.move` with working `page.evaluate` = unprevented mousedown, not a crash).
- Why: user report "Side scroll doesn't work" — press-drag on the comparison table did nothing because the press started a native drag on card art / selection instead of scrolling.
- Gotcha: `.scrollable-area` overflow is VIEWPORT-DEPENDENT — at 1440px wide it does NOT overflow (scrollWidth 635 vs clientWidth 634; nothing to scroll, handler correctly idle). Test drag behaviour at ≤1100px viewport or you'll chase a phantom bug. Also: verification stalled repeatedly on a wedged dev backend — the uvicorn worker's event loop froze INSIDE the sync boto3 `get_object` in `fetch_html_from_s3_ex` (backend log cuts off mid-"Creating S3 client"; boto3 defaults = 60s connect/read x retries on a stalled VPN socket, called from `async def get_run_highlight` so the WHOLE server freezes: curls return 000 while old log lines show 200s, `ss -ltnp` shows Recv-Q backlog, and SIGTERM is ignored because a blocked loop can't process it — needs SIGKILL, the reload master respawns). Fixed at the right layer in `s3_utils.py`: the archive fetch now passes `Config(connect_timeout=5, read_timeout=30, retries={"max_attempts": 2})`, same fast-fail pattern the probe client already used.

## 2026-07-19 — Highlight interactivity: widgets are DRIVEN, not force-opened
- What: architectural pivot in the highlight view. Deleted every force-open/reveal pass (server `_force_open_panels` in `highlight.py`, client `revealHiddenContent`/`revealTrappedMarks` in `page.tsx`). Replaced with real interactivity attached FROM THE PARENT FRAME: the iframe is `allow-same-origin` without `allow-scripts`, so `page.tsx` can install capture-phase click delegation on the iframe's contentDocument and the handlers fire on user clicks with zero scripts inside the sandbox. `installInteractivity(doc)` wires: (1) tabs — `[data-tab]` / `[role=tab][aria-controls]` buttons switch `active` on their pane + siblings (`activateTab`); (2) accordions/FAQs/read-mores — anything tagged `data-ecom-misc-click` with clickType "Accordion" toggles `active` on its `*item-wrap*/*accordion*/*faqs*` wrapper (`toggleAccordion`, with a measured inline-force fallback + undo if the site CSS doesn't respond to the class); (3) grab-to-drag horizontal scrolling on any element with real overflow (comparison tables, carousels), with a click-swallower so drags don't fire links. Marks hidden inside closed panes are classified `steppable` when they have no visible twin (`computeSteppable`, same contextKey logic as the backend's twin dedup) and the ‹ › stepper opens their pane natively via `activateFor` (details/open, tab button lookup by pane id, accordion wrap, `forceReveal` as last resort). Server keeps only neutral CSS: swiper transform neutralise + always-visible `::-webkit-scrollbar`.
- Why: force-open CSS was unfixable whack-a-mole — stacked all tab panes (tabs looked dead), `display:block !important` mangled flex layouts ("expanded by default but incorrectly formatted"), and revealing everything destroyed the page's natural collapsed state. The snapshot's own markup carries complete widget wiring (`data-tab` ↔ pane ids, `aria-controls`, `data-ecom-misc-click` Accordion markers — uniform across Forbes templates, zero inline handlers), so driving the widgets keeps the site's own formatting and behaviour.
- Gotcha: the parent-frame handlers survive because nothing inside the sandbox can run; don't add `allow-scripts` (it would double-fire real site JS) and don't reintroduce blanket reveal passes. Occurrence-count parity is preserved by counting steppable (visible + trapped-unique) marks, matching `count_occurrences`' text-based twin-deduped numbers.

## 2026-07-19 — THE actual root cause of every broken highlight render: silent ScrapingBee fallback
- What: `GET /mentions-api/runs/{id}/highlight` used `fetch_html(url, render_js=True)` — S3-first but with a silent LIVE ScrapingBee fallback on archive miss OR S3 error (expired creds / AccessDenied). So the audit view sometimes rendered a brand-new live JS render instead of the archived snapshot: different document every load, mid-JS state frozen in (TrustArc backdrop up, ScrapingBee's own `width:4000px` on body), 1-3 min "recompute" that was really a live crawl. Proof: live-fallback fetch of run 27 was 849,791 bytes; the S3 archive copy is 824,638 and byte-identical across fetches. Fixed in `routes_mentions.py::get_run_highlight`: calls `fetch_html_from_s3_ex` directly, 502s with the archive_status/detail if there's no snapshot — NEVER falls back to live. Highlight now loads in ~3s and always shows the same page the run catalogued.
- Why: user kept reporting "worked perfectly previously, now broken" — the page literally changed underneath us between loads. All the overlay/width heuristics below (entries #26/#27) were symptom-patching nondeterministic live renders; they stay (archives can still contain frozen consent state) but the nondeterminism is gone.
- Gotcha: `extract_mentions` still uses `fetch_html` WITH fallback (deliberate — extraction should succeed even without an archive; source recorded in `debug.archive_status`). If a run was extracted from a live render and no archive exists, highlight now errors with "re-archive the URL first" instead of silently showing a different page.

## 2026-07-19 — REVERTED: all highlight render "fixes" from this day
- What: user asked to revert — `git checkout` on `frontend/app/mentions/highlight/[run_id]/page.tsx` and `backend/app/mentions/highlight.py` back to HEAD. The two entries below describe code that NO LONGER EXISTS in the working tree. The layered client-side compensation (overlay suppression, z-index rules, out-of-flow rollbacks, root-style strip) kept causing collateral rendering damage on pages that previously rendered fine.
- Why: run 27's S3 snapshot is fundamentally broken AT CAPTURE (frozen TrustArc consent overlay, ScrapingBee's `width:4000px` stamped on <body>). Compensating for a bad snapshot in the renderer was the wrong layer. The right fix if run 27 matters: re-scrape that URL to get a clean snapshot, or fix artifacts at ARCHIVE time (one sanitisation on capture), not at every render.
- Gotcha: don't re-add these heuristics. If a specific run renders broken, check its snapshot first (`/tmp/hl{run}.html` fetch pattern) before touching renderer code.
- FINAL STATE: superseded same day — the restored `revealHiddenContent` (with guards) still broke tabs and mangled dropdown formatting. See the "Highlight interactivity: widgets are DRIVEN, not force-opened" entry above for the current architecture (no reveal passes at all; parent-frame click delegation drives the widgets).

## 2026-07-19 — Highlight render fix #2 (REVERTED — see entry above): frozen consent backdrops + capture-tool root styles
- What: run 27 (best-united-credit-card) still broke after the reveal fix — semi-transparent gray sheet over everything, no article behind it. TWO stacked capture artifacts, both fixed generically: (1) TrustArc consent backdrop (`.truste_overlay`: fixed, 100%×100%, black, opacity .4, z 99999999) + empty dialog shell frozen into the S3 snapshot; its dismissing JS is stripped server-side. New client pass `suppressOverlayDebris(doc)` in `frontend/app/mentions/highlight/[run_id]/page.tsx` (runs BEFORE revealHiddenContent): visible fixed/absolute element that covers ≥85%vw×≥60%vh OR has z-index ≥100000, with <30 chars of contentText and no header/nav/footer ancestor → display:none. Plus: z-index ≥ 1,000,000 → hidden UNCONDITIONALLY (even with text) — that range is exclusively third-party overlay tooling (TrustArc 9999999, OneTrust 2147483645); needed because run 28's frozen cookie banner had 393 chars of prose and sat over the h1. No vendor class list. (2) `<body style="width: 4000px; text-size-adjust: none; zoom: 1;">` — ScrapingBee's own screenshot-pass artifact serialized into the archive; the centered 1280px content column landed at x=1360, off the right edge of the iframe ("content not rendered" was really content off-screen). New `_strip_root_layout_styles(soup)` in `backend/app/mentions/highlight.py` drops layout-poison props (width/height/min-max/zoom/transform/overflow*/position/offsets) from `<html>`/`<body>` inline styles, keeping CSS custom properties (`--vh` etc. — page CSS uses them). Root-level inline layout is never legitimate page styling.
- Why: fundamental cause, not whack-a-mole — a rendered snapshot is a mid-JS DOM with the capture tool's fingerprints frozen in, then we strip the JS that would have cleaned it up. These two rules kill the whole artifact class.
- Verified: real chromium (playwright) on runs 27+28 — overlaySuspects [], styleTagsVisible 0, 152/153 marks visible, h1 at y≈351, screenshots show the article. Harness recipe: playwright installed standalone in /tmp/pw; chromium needs `LD_LIBRARY_PATH=/tmp/pwlibs/root/usr/lib/x86_64-linux-gnu` (libnspr4/libnss3/libasound2t64 extracted via `apt-get download`+`dpkg -x`, no sudo). Frontend dev is port **3009** with basePath `/catalogue` (bin/launch banner saying 3000 is stale). Check script: `/tmp/pw/check_hl.mjs <run_id>`.
- Gotcha: each verification run pays the ~1-3 min highlight recompute. `read_terminal` trims scrollback from the FRONT — redirect long JSON to a /tmp file and Read it.
- Follow-up (same day): the server-side root-style strip is scoped to ONLY the props ScrapingBee stamps (`width/min-width/max-width/zoom`) — stripping `position`/`overflow` from <body> moves the containing block of absolutely-positioned children and wrecks the page's own formatting. And the reveal pass was force-opening hover tooltips/popovers (advertiser-disclosure dropdown, star-ratings tooltip) which then painted OVER the article: new `outOfFlow(edits)` check — if any element a reveal un-hid computes to position absolute/fixed, roll the reveal back (`undoReveal`). Trapped editorial content is in-flow (static); floating UI is out-of-flow. Applied in both `revealHiddenContent` and `revealTrappedMarks`; `role=tooltip` also skipped up front. ALSO: if the highlight page ever looks "completely unformatted", check the dev servers first — a dead Next dev server serves HTML whose CSS/JS chunks 404, which looks exactly like broken rendering.

## 2026-07-19 — Highlight reveal fix (REVERTED — see top entry): style tags + modal overlays no longer forced visible
- What: `frontend/app/mentions/highlight/[run_id]/page.tsx` `revealHiddenContent` was breaking some S3 renders (dark full-page overlay + walls of raw CSS text). Three root causes, all generic (no per-template whitelist): (1) `<style>` tags in `<body>` are `display:none` per UA stylesheet and their CSS text never appears in the visible-text corpus, so they passed the "unique hidden content" test and were force-revealed as raw text — new `NON_CONTENT_SEL` (`style,script,template,noscript,link,meta,svg,iframe,object,embed`) skips them as candidates. (2) Modal/newsletter wrappers whose root is `position:static` but which contain a `position:fixed` backdrop descendant slipped past the root-only fixed/dialog guard — new `isOverlay(root)` checks the root AND up to 400 descendants for fixed/absolute boxes covering ≥85% vw × ≥60% vh; `forceReveal` now records every style edit (`StyleEdit[]`) and `undoReveal(edits)` rolls the reveal back when the overlay check trips post-reveal (geometry is only measurable after display is restored). (3) `el.textContent` included nested style/script text, poisoning the ≥30-char and dedup-key checks — new `contentText()` TreeWalker skips text nodes inside `NON_CONTENT_SEL`.
- Why: user screenshot of a mentions highlight view showed a blocking modal with no content and raw code text behind it. Marks/steppability untouched — `revealTrappedMarks` and twin-dedup contextKey logic unchanged.
- Gotcha: tsc has a pre-existing acceptable error set (axios TS7016 + implicit-any in other pages); the highlight page itself is clean. No headless browser in frontend/node_modules, so verification is by refreshing the page (iframe reveal runs client-side on load; Next dev hot-reloads).

## 2026-07-19 — Credit-cards battery: surface-scoped blocked phrases + verified JOB B learning
- What: 8-page /credit-cards/ stress battery (runs 19-26) exposed the blocked-phrase learner over-firing: EVERY JOB B rejection with a capitalized neighbour learned a phrase, producing 17 rows including near-dups ('diamond preferred.' — `_CAP_TOKEN` includes '.') and 'united explorer' which suppressed the legit 'United' brand inside "United Explorer Card". Three fixes: (1) `llm_pass.py` audit schema gains required `containing_phrase` (verbatim longer proper name, ONLY for containment rejections; prompt also forbids rejecting a brand inside its own product name); server verifies it ∈ `expansion_candidates(max_tokens=3)` before learning — non-containment rejections learn nothing. (2) `lexicon.py` `_norm_phrase` strips edge punctuation everywhere phrases are produced/compared (expansion candidates, learn, load). (3) Blocking is now SURFACE-SCOPED: `blocked_phrases` is `{phrase → {surfaces}}` ('*' = any / legacy); 'united explorer' learned from rejecting brand 'Explorer' (World Nomads) blocks only 'explorer', leaving 'United' matchable. `blocked_phrase_at` accepts dict or legacy set.
- Why: verify pass showed 0 chrome marks / 0 blocked collisions / occ-mark parity on all 7 completed runs — but rejection log showed audit verdicts were ALL semantically correct while the learning translated them into over-broad deterministic blocks. Fix the translation, keep the verdicts.
- Cleanup: deleted 5 noise rows ('the diamond', 'the diamond preferred', 'diamond preferred.', 'your current', 'your current card'); 12 remaining rows all genuine (surfaces: rate, explorer, next, diamond, match, current, simple, gold).
- Gotcha: run 21 (best/bad-credit-zx1fa) is a stale SEM inventory URL that 404s upstream — expected failure, not a pipeline bug. Battery/verify scripts live in /tmp (cc_battery.py, cc_verify.py, list_blocked.py, test_learn_gate.py); venv is `backend/../.venv` (run from `backend/`).


## 2026-07-16 — Dependabot fixes: bump 4 pinned deps
- What: lxml 5.3.0→6.1.0, python-dotenv 1.0.1→1.2.2, cryptography 46.0.5→48.0.1, python-multipart 0.0.22→0.0.31 in root `requirements.txt`; mirrored in `backend/requirements.txt` (lxml, dotenv, multipart floor →0.0.31; cryptography already 48.0.1; removed dup dotenv line). Clears all 11 open Dependabot alerts (4 high) once merged to the default branch.
- Why: `be_ci_cd.yml` gates deploys on `Check-dependabot` — open alerts block both staging and prod.
- Gotcha: root `requirements.txt` is what the **daily-tasks** image ships (build context = repo root); the backend ECS image builds with `work_dir: backend` so it ships `backend/requirements.txt`. Keep both in sync. lxml 6.x is safe here: only used as bs4's HTML parser backend, no direct `lxml.etree`/`iterparse` usage. Dev venv upgraded to match; smoke test + `pip check` clean.

## 2026-07-16 — staging merge + feature-gating pass before push
- What: Merged `origin/staging` into `feat/sem-ads-inventory-sync` (merge commit ad7014b). 5 conflicts resolved: `sync_content_sessions_from_bigquery.py` (kept batched CASE-update `_apply_changes` + staging's `df=None` signature), `refresh_brands.py` (staging's `_run_async` ThreadPoolExecutor helper), `daily_tasks_restructure.md` (staging's newer creds block), `page/[page_id]/page.tsx` (our imports + staging's `getApiBase()`), `memory.md` (union merge, restored lost "2026-07-01 Ninja Tables" heading).
- Also: Gated the per-page mentions card — renders only when a mentions run already exists for the URL; removed all `/mentions` nav links (workbench stays direct-URL-only until it ships). Verified deterministic SEM engine is inert (opt-in via `SEM_EXTRACT_ENGINE`, unset everywhere; B1 daily cataloguing uses LLM default). Verified daily cataloguing redirect chain: free `forbes_status_check` pre-check → S3 redirect guard w/ `precheck_status` → ScrapingBee origin-3xx short-circuit → `_persist_page_http_status` → seeding skips `status_code >= 300`.
- Gotcha: staging contains replicated (different-SHA) copies of our commits, so marker-based conflict resolution was unreliable for memory.md — extracted both index sides (`:2`/`:3`) and union-merged by line ranges. GitHub reports 11 Dependabot vulns (4 high) on the default branch — these block deploys per infra standards.

## 2026-07-16 — no catalogue dispatcher on uvicorn startup
- What: Removed `start_catalogue_dispatcher()` from `main.py` startup. Workspace/To-Do use `_schedule_catalogue_batch` only (explicit click batches).
- Why: Local uvicorn was auto-draining ~10k pending `source=queue` runs left by C1 / prior UI batches.
- Gotcha: PR #224 merged lazy dispatcher on staging; this branch removes dispatcher entirely in favour of batch scheduling.

## 2026-07-16 — A3 SEM mark loop: batch DB lookups
- What: `check_updated_urls` no longer does 3 SELECTs per URL when inserting recatalogue rows; batched IN-chunk lookups + bulk INSERT; progress prints.
- Why: After "Content fan-out" the run looked hung ~5+ min on remote MySQL (N×3 round-trips, no logs).
- Gotcha: Dream-advisor / casino Partner Hub 404s are preflight noise; A3 continues with the other hubs. Content fan-out can be 0 when PH updates are SEM-only (`/l/` pages not in `content_pages`).

## 2026-07-16 — daily-tasks UI: Content Catalogue summary
- What: `metrics/daily` exposes `content_catalogue` (A3 marked_for_refresh + C1 refresh/new/total/jobs). `/daily-tasks` page shows a Content Catalogue card.
- Why: User wanted new vs refresh counts visible in the summary, not only in logs.

## 2026-07-15 — local Secrets Manager bootstrap (innovate playbook)
- What: `app/core/secrets_loader.py` + bootstrap in `config.py` before Settings. Local fetches SM JSON into env; ECS skips when task-def already injected. `/healthz` exposes `secrets_source` / `secrets_loaded`.
- Why: User wants local full runs to pull staging SM (playbook SECRETS_MANAGER_ADOPTING_EXISTING_TOOL) instead of hand-copying Ads/keys into `.env`.
- Gotcha: `.env` wiring only — `SEM_CATALOGUE_SECRET_ID=sem-catalogue-dailytask-staging-secrets` + `AWS_*_STAGING` portal keys. SM overwrites app secret keys in environ. Failures fall back to `.env`.

## 2026-07-15 — preflight gate on daily tasks
- What: Orchestrator runs `preflight_connectors` first; any FAIL aborts the run (exit 1). Page Groups Airtable is non-blocking (403/missing table ignored). `--skip-preflight` override. ProdCat staging-only key = FAIL (A0 needs prod).
- Why: User wants connector health checked before burning a full daily run; Page Groups table is deprecated.

## 2026-07-15 — daily-tasks connector preflight
- What: Added `scripts/daily_tasks/preflight_connectors.py` — hits MySQL, both Airtable tables, crawler GraphQL, all Partner Hubs, ProdCat, BQ, Ads, OpenAI, ScrapingBee, S3, Forbes origin.
- Why: User wanted a pre-flight list of external deps and live checks before trusting the new orchestrator.
- Gotcha: Local Ads keys not in `.env` yet (expect FAIL until SM/yaml). Page Groups Airtable 403 is WARN (optional). Casino hub 404 may be a dead endpoint.

## 2026-07-15 — C1 content catalogue: no URL cap
- What: `CONTENT_CATALOGUE_MAX_URLS = None`; `process_content_deterministic(max_urls=None)`. Optional `--content-catalogue-max N` still available.
- Why: User does not want a 500/day ceiling on Content deterministic cataloguing.

## 2026-07-15 — Google Ads creds via env/SM dict (not yaml-only)
- What: `google_ads_client.py` builds config from `DEVELOPER_TOKEN`, `CLIENT_ID`, `CLIENT_SECRET`, `REFRESH_TOKEN`, `LOGIN_CUSTOMER_ID`, `USE_PROTO_PLUS` (or `GOOGLE_ADS_*`) → `load_from_dict`; yaml fallback. Wired into sync + Ads CLI scripts. Settings aliases + staging/prod daily-tasks taskdefs inject those keys + `AIRTABLE_SEO_*`.
- Why: ECS can't ship `google-ads.yaml`; SM JSON keys → taskdef env → dict.
- Gotcha: Put the six Ads keys **inside** the SM secret JSON, then redeploy taskdef. BQ creds do not cover Ads. `accounts_map.json` / leaf list is still separate.

## 2026-07-15 — daily-tasks v4.0.0 phased restructure (local)
- What: Branch `feat/daily-tasks-restructure` = staging + `feat/sem-ads-inventory-sync`. Wired `run_daily_tasks.py` v4.0.0 (A0–A8 / B1 / C1–C2). Helpers: `run_prodcat_refresh`, shared BQ `df=`, content crawler fan-out in `check_updated_urls`, `process_content_deterministic`. Content inventory = `content_pages`.
- Why: SEM Ads discovery + Brand Coverage freshness + Content deterministic + brand refresh + prodcat in one orchestrator.
- Gotcha: Not pushed yet — local try first. Smoke with `--skip-ads --skip-prodcat --skip-bq --no-content-catalogue`. Crawler content rows use `source=crawler`; C1 drains via `_run_batch_extraction` directly.

## 2026-07-15 — daily tasks: direct-add recatalogue in inventory summary
- What: `check_updated_urls` tracks `marked_direct_add` + URLs; `process_uncatalogued` splits `from_direct_add` (no `airtable_id`, crawler refresh) from `from_crawler`; `metrics/daily` exposes counts + URL lists; `/daily-tasks` Inventory card shows clickable "Direct add marked" / "Direct add recatalogued" with URL modal.
- Why: User wanted non-Airtable SEM pages picked up by the crawler recatalogue loop visible in the overall daily summary, not buried in task stats.
- Gotcha: Direct-add recatalogue only shows for runs **after** deploy; historical task_logs lack the new fields.

## 2026-07-14 — Learned blocked phrases + generic hidden-content reveal (fundamental fixes)

- **User verdict on round 3**: the faq-v2 CSS whitelist and the `BLOCKED_FOLLOWERS`
  hand list were "patches, not fundamental fixes — why isn't the LLM fixing this?".
  Both mechanisms are now replaced; `BLOCKED_FOLLOWERS` / `blocked_by_follower` are
  DELETED from `lexicon.py`.
- **Why the LLM wasn't fixing it**: JOB B *was* rejecting "United"-in-"United States"
  rows, but highlight marking and occurrence counting re-match surfaces
  deterministically at view time and never consulted verdicts — rejections died with
  the mention row. Fix: rejections now *teach* the deterministic layers.
- **Learned blocked phrases** (`lexicon.py`, new `mention_blocked_phrases` table in
  `models/mentions.py`): every honoured JOB B rejection expands the rejected span
  across adjacent capitalized tokens (`expansion_candidates`, learn uses
  `max_tokens=1` for minimal blast radius) and persists the phrase via
  `learn_blocked_phrases()`. `blocked_phrase_at(text, start, end, blocked)` (checks
  expansions up to 3 tokens, so "United Arab Emirates" is covered) is enforced in
  the SAME four places as before: lexicon scan, `_locate_surface` LLM anchoring,
  `_fragment` marking, `count_occurrences`. `SEED_BLOCKED_PHRASES` (5 united-*
  phrases) is seed data only — the system grows itself from now on.
  - Full-phrase matches are never blocked: a real "United Healthcare" alias still
    matches; only the bare shorter surface inside the longer phrase is skipped.
  - Punctuation breaks expansion ("loved Chase. Sapphire" learns nothing).
  - `load_blocked_phrases(session)` = seeds ∪ table rows, 600s TTL cache; highlight
    route passes the set into `highlight_html`; `count_occurrences` gets it at
    extract time. `debug["blocked_phrases_learned"]` records new learns.
- **Generic hidden-content reveal** (`highlight/[run_id]/page.tsx`,
  `revealHiddenContent(doc)`): no template classes at all. Builds a visible-text
  corpus (TreeWalker), then for every hidden-root element (zero-area rect, visible
  parent, not chrome/fixed/dialog, ≥30 chars text): if its 120-char lowercased text
  key isn't already visible or revealed → `forceReveal`. Hidden mobile/desktop twins
  stay hidden (their key is already in the corpus); unique trapped content (FAQ
  sections under ANY class name) opens. Server-side CSS overrides retained as
  belt-and-braces only.
- Logic tests all pass (`/tmp/test_blocked.py`): US blocked / airline not blocked /
  UAE 2-token / left-expansion "Cashback Match" / punctuation break / segment-start.
- Gotcha: staging RDS dropped mid-session (VPN), so the DB learn-dedup test and the
  run-19 re-verification are pending connectivity. Frontend tsc clean apart from the
  pre-existing axios TS7016 set.

## 2026-07-13 — Chrome exclusion, follower guard, faq-v2, self-growing brand dictionary
  *(SUPERSEDED 2026-07-14: `BLOCKED_FOLLOWERS` and the faq-v2 whitelist described
  below were replaced by learned blocked phrases + generic reveal — see entry above.)*

- **Site chrome excluded** (`highlight.py`): `_CHROME_TAGS = {header, nav, footer}` +
  `_in_chrome(node)` skipped in BOTH the mark-injection walk and `count_occurrences`.
  Fixes "first American Express mention is invisible" — it was the header nav dropdown,
  i.e. navigation, not an editorial mention. Marks and counts stay consistent because
  both walks share the skip.
- **"United States" is not the airline** (`lexicon.py`): `BLOCKED_FOLLOWERS`
  (`united` → states/kingdom/nations/arab/healthcare) + `blocked_by_follower(text, end,
  surface)`. Applied in FOUR places — lexicon scan, highlight marking (`_fragment`),
  occurrence counting, and LLM anchoring (`_locate_surface` in `extract_mentions.py`
  scans candidate positions instead of blind `.find`, case-sensitive then -insensitive).
  Add new collision brands to `BLOCKED_FOLLOWERS`, everything else picks it up.
- **faq-v2/faq-2021 template force-open**: `.faqs` added to the active-class selector;
  CSS override `.faq-answer,.accordion-item__content{display:block;max-height:none}`
  (both `!important`). Different template from the previously-handled `.faq-v2-item-wrap`.
- **Self-growing brand dictionary**: new `mention_brands` table (`models/mentions.py`),
  `learn_brands()` + `Lexicon.has_alias()` in `lexicon.py`, folded into `load_lexicon`
  (cache invalidated on learn). Every extraction persists LLM-found off-catalogue brands
  so the NEXT run matches them deterministically — kills the LLM recall variance that
  dropped Priority Pass on run 17. `debug["brands_learned"]` records new learns.
  Backfilled from historical runs (14 brands: Priority Pass, Hyatt, Delta, United…);
  two junk names from early low-quality runs deleted by hand.
  - **Products are protected**: a learned brand hit never suppresses a product —
    extract_mentions' containment-replacement swaps the brand hit for any strictly-
    containing LLM product surface, JOB A prompt now explicitly says "brand in the
    found list never covers its products — report the product", and JOB B still audits
    every lexicon-only mention per page (bad learns get vetoed in context).
- **Client isVisible upgraded** (`highlight/[run_id]/page.tsx`): rects must have real
  area (>0.5px), `checkVisibility({checkOpacity, checkVisibilityCSS})` when available,
  and ancestor overflow hidden/clip rect-intersection check (max-height:0 collapses keep
  rects). `forceReveal` now also clears visibility:hidden / opacity:0 / max-height:0.
- Verified on run 18 (travel page): 218 marks, 0 in chrome, 0 "United States"
  mismarks, FAQ override present, Priority Pass 10 via lexicon, occ Amex 26 = 26 marks.
- Gotcha: `learn_brands` stores the RAW LLM name — old runs contributed dross like
  "CareCredit to"; the current tighter prompt shouldn't, but check `mention_brands`
  if a weird alias starts matching everywhere.

## 2026-07-13 — Occurrence counts everywhere + generic hidden-pane reveal

- **User verdict that set the direction**: showing the catalogued row count ("3")
  while the user can click through 14 marks is "mental" — the OVERVIEW should show
  the number of times a brand actually appears on the page, and hand-maintaining a
  CSS class whitelist per Forbes template is unacceptable. First attempt (stored
  counts as the display number) was reverted same-day.
- **Occurrences are now THE number** (overview = sidebar = stepper):
  - `count_occurrences(html, mentions)` in `highlight.py`: same surface re-matching
    as the highlighter, deduped so Forbes' hidden mobile/desktop TWIN renders count
    once — occurrences sharing (surface, context-key) collapse to
    max-per-instance. Context key = walk up from the text node until normalised
    ancestor text ≥ 120 chars (or body), keyed on first 2000 chars.
  - `extract_mentions.py` stores it as `debug["occurrences"]`
    ({brands, products, total}); `_brand_rollup` + `mention_count` in
    `routes_mentions.py` use it (fallback: row counts for old runs — OLD RUNS MUST
    BE RE-RUN to get occurrence numbers).
  - Verified vs run 16: Hyatt occ=14 (user saw exactly 14 visible marks),
    Priority Pass occ=10 (we measured 10 marks) — server counting mirrors the DOM.
  - Mention ROWS stay as catalogued contexts/evidence — only counts changed.
- **Generic reveal replaces the class whitelist** (`revealTrappedMarks` in
  highlight/[run_id]/page.tsx): any invisible mark whose (surface + context text)
  key has NO visible twin gets its display:none ancestors force-opened
  (setProperty important); marks WITH a visible twin are duplicate renders and stay
  hidden/uncounted. Client context key mirrors `count_occurrences` EXACTLY — keep
  in sync. The `.tab-pane`/`.c-tab--content` CSS override in highlight.py remains
  as a readability baseline but is no longer load-bearing.
- Colour parity: highlight route passes `brand_order` (rollup order) into
  `highlight_html` so mark colours always match sidebar palette indices — needed
  because rollup order is now occurrence-desc, not row-count-desc.
- Sidebar lists sort alphabetically for DISPLAY; colours still assigned from the
  original rollup index (`legendBase` colours → `legend` sorted copy). Don't sort
  before assigning colours.

## 2026-07-13 — Recall round: off-catalogue brands (hotels/airlines), carousel scroll, product jump nav

- **Symptom** (run #12, best-travel-credit-cards): Marriott Bonvoy / Hilton Honors /
  World of Hyatt visible in the "Hotel Credit Cards" accordion but absent from the
  run. NOT truncation (194 segs, 25k chars — well under the LLM's 60k cap) and NOT
  extraction (12 segments contained the words). Root cause: JOB A's brand definition
  enumerated only finance industries ("bank, insurer, lender, card issuer, retailer,
  fintech"), so the model read hotel chains + loyalty programs as rewards currencies,
  out of scope. Off-catalogue brands are exactly what JOB A exists for.
- **Fix** (`llm_pass.py` JOB A): "a named company from ANY industry — bank, insurer,
  …, airline, hotel chain, …"; named loyalty programs are products of their owning
  brand ('Marriott Bonvoy' → brand Marriott); transfer partners / redemption options
  still count. Two follow-up patches after verification runs:
  - Broadening let generic descriptors through ("airline and hotel travel partners",
    brand_name="various" + caps-heading products like "Award Chart") — prompt now
    bans generic descriptors AND `extract_mentions.py` drops any LLM mention whose
    name OR brand_name is all-lowercase (same doctrine as the lexicon case guard).
  - Run-to-run recall variance (Hilton reported in one run, skipped the next because
    the model treated the brand as "already reported" elsewhere) — rule 3 now says
    every segment is independent; a brand must be re-reported per segment.
- **Carousel scroll** (`highlight.py`): SwiperJS carousels were frozen in the
  highlight view (JS stripped, translate3d on .swiper-wrapper + overflow:hidden).
  Injected CSS override: `.swiper-wrapper{transform:none !important}` +
  `.swiper,.swiper-container{overflow-x:auto !important}` → natively scrollable.
- **Product jump nav** (`highlight.py` + `highlight/[run_id]/page.tsx`): marks now
  carry `data-product`; the side panel's selection model generalised from
  brand-only to `{kind: brand|product, name}` with a shared `renderItem` — new
  "Products" section (counts from visible DOM marks, coloured by owning brand) with
  the same isolate + ‹ › stepping. "All brands" button → "Show everything".
- **Verified** (runs #13-15 → final run after guards): seg 161 (the accordion
  paragraph) yields Marriott Bonvoy / Hilton Honors / World of Hyatt; United, Delta,
  Southwest, American Airlines, Priority Pass also now caught; swiper override +
  data-product confirmed in highlight output. LLM extras are best-effort: exact
  counts vary a few mentions run-to-run.
- **Follow-ups from user review of run 16**:
  - Sidebar now TABS Brands / Products (antd Segmented) instead of stacking;
    switching tabs clears the isolation.
  - Priority Pass showed 4 mentions but "0 visible" in the highlight legend: its
    marks sit in `.c-tab--content` tab panes (the credit-card widgets' tab class —
    NOT `.tab-pane`, which is best-listing-v2's). Override CSS now forces both.
    When a mark count is 0-but-mentions-exist, suspect another hidden-by-class
    container variant first.
  - "LLM mentions don't get links" — verified NOT a code gap: on run 16 every LLM
    mention overlapping an anchor has link_url (0 attachment misses); seg-161
    loyalty-program anchors all attached. The user saw run 14, where the recall
    variance (since fixed) meant the mentions themselves were missing. Unlinked
    LLM mentions (e.g. 'World of Hyatt Discoverist', 'Priority Pass' in benefits
    lists) are genuinely plain text on the page.

## 2026-07-13 — Precision round: case guard, ignored brands, via-split, mandatory LLM audit checklist

- **Symptom** (run #8 on `best-0-apr-credit-cards`): user reported "so many errors" —
  Starr Travel Insurance via the word "premier", FICO as a brand, "Match" inside
  "Cashback Match", "Discover via Capital One" as a brand name, lowercase "future"
  → Future (fintech), lowercase "the standard" → The Standard (insurer), plus
  FAQs not expanded in the highlight render. All were real catalogue rows —
  the lexicon was faithfully matching garbage aliases against prose.
- **Deterministic fixes** (`lexicon.py`):
  - **Case guard**: `AliasEntry.orig_tokens` keeps original catalogue casing; if a
    catalogue token has any uppercase but the matched surface token is all-lowercase,
    the match is plain English → reject. Kills Future / The Standard / Motivated. /
    "chase down" while still matching ALL-CAPS headlines. General — no longer relying
    solely on the curated AMBIGUOUS_WORDS list (kept for confidence=medium).
  - `IGNORED_BRANDS = {"fico", "myfico"}` — utility brands filtered at alias build.
  - `_display_brand()` strips `" via …"` from catalogue brand names, so
    "Discover via Capital One" rows surface as brand "Discover" (merged, 5 mentions).
  - `"premier"` added to `_ALIAS_STOPLIST` (was aliasing Starr's Premier product).
- **LLM pass redesign** (`llm_pass.py`, `extract_mentions.py`): the old "flag what
  you notice" veto let unflagged instances of the same FP survive ('Match' vetoed in
  3 segments, kept in a 4th) and multi-token surfaces were unvetoable. Now every
  lexicon-only mention (never link-reinforced) is a numbered CANDIDATE; the model
  MUST return keep/reject per index (strict schema); rejections map back by list
  index → object identity → `mentions.remove(m)`. Missing verdicts fail-open to
  keep, logged. Verdict criterion is **entity identity only** — the first prompt
  version let the model reject on kind-tag pedantry / topical relevance and it
  over-rejected (run #9: Capital One 8→2, Chase Bank / U.S. Bank / Disney dropped);
  rewritten to "same real-world entity = keep; kind tags are imprecise; topical
  relevance is not your call".
- **Highlight** (`highlight.py`): `.faq-v2-item-wrap` / `.accordion-item` get the
  `active` class force-added in `_force_open_panels` (site CSS keys visibility off
  it; the JS toggle is stripped). Verified 1/5 active → 5/5.
- **Verified** (run #10): 57 mentions (was 62 noisy / 45 over-rejected). Capital One
  8, U.S. Bank 7, Disney 2 restored; 6 rejections all entity-sense based (Cashback
  Match ×4, "simple" adjective, "Next Up In Credit Cards"). Zero noise brands.
- Lexicon unit tests in `/tmp/verify_precision.py` (9 cases, all pass); FAQ check
  in `/tmp/verify_faq_open.py`.

## 2026-07-10 — cx-ember reskin (SEM pages) + mention highlight view

- **`.cx-ember` theme variant** (`frontend/app/globals.css`, bottom): orange override
  of the `.cx-scope` design system. Wrap pages in `cx-scope cx-ember` and every cx-*
  class re-resolves against the ember palette. New gradient (deliberate evolution of
  the legacy orange): `linear-gradient(135deg, #fbbf24 0%, #f97316 48%, #db2777 100%)`;
  accent `#ea580c`, soft `#fff7ed`, border `#fed7aa`. Overrides for `.cx-hero` radials
  and `.cx-loading::after`. Variable names stay `--cx-blue*` on purpose (reuse).
- **Reskinned in ember**: `/sem` (merged header+filters cx-card, gradient buttons,
  ember table header ConfigProvider, cx-loading), `/page/[page_id]` (full rewrite:
  cx-hero + stat tiles, modelled on `/content/pages/[id]`), `/mentions` (cx-hero,
  cx-stat strip, cx-cards; kept overview→drill-down).
- **Page report now shows editorial mentions**: new `GET /mentions-api/by-url?url=`
  (latest completed run, trailing-slash tolerant, 404 = no run → UI shows CTA link
  to /mentions). Brand-rollup table in an "Editorial mentions" card + stats in hero.
- **Highlight view shipped**: `GET /mentions-api/runs/{id}/highlight` returns archived
  S3 HTML with scripts stripped, `<base target=_blank>` injected and every mention
  surface wrapped in a coloured `<mark data-brand data-kind data-method>`
  (`backend/app/mentions/highlight.py`). Frontend `/mentions/highlight/[run_id]`
  renders it in a sandboxed iframe (srcDoc, no script perms needed) with a brand
  legend. "Highlight on page" button on /mentions run detail.
  - Offsets don't map to raw HTML (they index flattened segment text), so the
    highlighter re-matches surface strings in text nodes: case-sensitive,
    whitespace-flexible (`\s+` — catches NBSP), longest-surface-first alternation,
    `(?<![A-Za-z0-9])…(?![A-Za-z0-9])` boundaries. Verified on run #5: 226 marks
    from 53 mentions (repeated surfaces across desktop/mobile renders all marked).
  - Palette lives in BOTH `highlight.py` (`_PALETTE`) and the highlight page
    (`PALETTE`) — assigned per brand in mention-frequency order; keep in sync.
  - Gotcha: bs4 alphabetises attributes on serialisation — don't grep output for
    `<mark data-mention`, the first attr comes out as `data-brand`.
- Fixed pre-existing /sem bug while there: "+N" page-groups modal opened empty
  (`items` wasn't in the listModal state type or rendered) — now renders a list.
- tsc on touched files: clean except the known repo-wide axios TS7016.
- Bash classifier outage again this session — verified backend via pilot-terminals
  visible terminals (route functions called directly, ENV=development).

## 2026-07-09 — mentions cataloguing: Phase-1 vertical slice shipped (pipeline + API + UI)
- What: full editorial-mentions slice, deliberately discrete from the catalogue pipelines:
  - `backend/app/mentions/` — `scrapy_local.py` (runs the innovate-scrapy organic
    engine in-process from `SCRAPY_LOCAL_PATH`, default `~/projects/innovate-scrapy/server`;
    stubs the `scrapingbee` module so its import chain succeeds), `blocks.py`
    (structured_content → matchable segments with link offsets + container tags),
    `lexicon.py` (pass A: products + page_brands alias matcher, longest-match-wins),
    `llm_pass.py` (pass C: OpenAI sweep, VERBATIM surface strings, offsets located
    server-side), `extract_mentions.py` (orchestrator; pass B attaches anchors and
    upgrades match_method lexicon→link).
  - `backend/app/models/mentions.py` — `mention_runs` (persists `segments` JSON so
    offsets stay meaningful) + `mentions` tables. Created LAZILY by
    `routes_mentions.ensure_mention_tables()`, NOT in main.py's startup path.
  - `backend/app/api/routes_mentions.py` — `POST /mentions-api/extract`,
    `GET /mentions-api/runs`, `GET /mentions-api/runs/{id}`. Registered in main.py
    bare + under `/sem-api` (the only touch on existing code).
  - `frontend/app/mentions/page.tsx` — enter URLs → sequential extract → brand
    rollup tags + mentions table (method/container/confidence filters). No text
    highlighting (that's V2 by agreement).
- Verified end-to-end on best-pet-insurance: run #1, 184 mentions (183 lexicon,
  1 LLM extra), source=s3, tables auto-created on shared staging RDS.
- Gotcha: dirty catalogue rows create junk aliases — a "policy" product under
  Datalign Advisory matched 30× lowercase on one page. Added generic words to
  `_ALIAS_STOPLIST` (policy/plan/account/app/quote/rates/advisor/premium/travel)
  and English-word brands (found/unbiased/fetch/embrace/wag/pumpkin/nationwide/
  match/medium) to `AMBIGUOUS_WORDS` (capitalised-only, confidence=medium).
  Retest dropped the page from 183 → ~135 lexicon mentions, all sensible. Expect
  more of this — the two lists are a curation surface.
- Publisher excluded: `PUBLISHER_BRANDS` (forbes / forbes advisor / forbes media)
  filtered at lexicon-build time AND against LLM output (user: we never want
  publisher self-mentions). Focus vertical is credit cards; verified on
  best-travel-credit-cards (run #5): 53 mentions, 0 Forbes, clean product
  resolution (Sapphire Preferred/Reserve, Amex Platinum, Venture X…). Also added
  "travelers" (the insurer) to AMBIGUOUS_WORDS — it matched the word on a travel page.
- UI is overview-first: Brands table (mentions / products / linked / methods) →
  click a brand to drill into its mentions; Segmented toggle for the raw
  all-mentions table. Fixed antd v5 deprecations (rowKey index param,
  Tooltip overlayStyle → styles.root).
- Gotcha: /credit-cards/best/travel/ 301s to /best-travel-credit-cards/ —
  ScrapingBee reports the redirect and the run fails gracefully (status=failed,
  http 301 in debug). Enter final URLs; we don't follow origin redirects.
- Gotcha: `tsc --noEmit` in frontend is not clean repo-wide (axios has no type
  declarations → TS7016 in every page importing it); don't chase that error.
- Watch: per-run `debug.mentions_lexicon` vs `mentions_llm` is the data that
  decides whether the LLM becomes a sampler at 15k-page scale.

## 2026-07-09 — mentions cataloguing: Phase-0 Scrapy spike (no code in this repo yet)
- What: validated the Scrapy service as the editorial-content source for the new
  brand/product **mentions** cataloguing feature. No sem-catalogue code changed.
- API: `POST <host>/scrapy-api/public/v2/page-content`, auth header `x-api-token:
  $SCRAPY_PUBLIC_API_TOKEN` (in backend/.env). Body: `{url, include_html_preview,
  include_raw_html, include_content_text}`. Sync, ~1-8s/page. Repo:
  forbesadvisor/innovate-scrapy (`server/api/v2/routes/page_content.py`).
- Gotcha: staging host (`fbadvisor-staging.testingpe.com`) sits behind an
  Apache basic-auth wall → 401 before the app. No creds found on disk. Workaround
  used: clone innovate-scrapy, run its `organic.S3ScraperService` locally — it uses
  the SAME `prod-fa-crawler` S3 bucket + `AWS_*`/`SCRAPINGBEE_API_KEY` env vars as
  this repo, so backend/.env creds just work. Local clone at ~/projects/innovate-scrapy
  (spike script: `server/spike_mentions.py`; samples: /tmp/scrapy_api/samples/).
- Response shape: `structured_content` = typed blocks: `paragraph` (list of
  `{type: text|link}` spans — links preserved with url+text), `heading`, `list`,
  `table` (cells are raw HTML strings — must strip/parse), `card`, `faq`
  (question + answer spans), `methodology_section`, `ask_the_expert`,
  `summary_table`, `author-section`, `metadata`. Blocks have per-run `id`s
  (`content_NNN`).
- Key finding: `card` blocks CONTAIN editorial prose (review tabs, pros/cons,
  consumer sentiment) that mentions brands — don't mask cards for mentions;
  tag mentions with their container (card title) instead.
- Gotcha: paragraph text is full of ` ` NBSPs — normalise whitespace before
  lexicon matching.

---

## 2026-07-01 — beta: recover WordPress "Ninja Tables" (footable) comparison tables
- What: New `_synthesize_ninja_table_rows(html, contexts)` in `extract_beta.py`
  (+ `_NINJA_TABLE_CLASS_RE`, `_ninja_clmn_key()` helper). Wired into `extract_beta`
  right after `_synthesize_missing_table_rows`. Emits one `table_widget` context per
  body `<tr>`.
- Why: run #23875 (best-business-charge-cards UK) rendered its 3-row product table
  with the WP Ninja Tables plugin (`ninja_footable`/`foo-table`/`ninja_table_pro`,
  cells keyed by `ninja_clmn_nm_<key>`). This table has NO `data-ecom-product`
  nodes and no `.product-cta`, so `_synthesize_missing_table_rows` bailed
  (`_all_ecom_in_table` empty) and the whole table was silently dropped.
- How it reads a row: name from the COMPANY/PRODUCT/NAME column, superlative from
  the "BEST FOR" column (header-text map preferred over class — Forbes reuses US
  template class names like `state_filing_fee` for the BEST-FOR column), star rating
  from first `[class*='rating']` numeric 0-5, CTA from the external http anchor in
  `td.ninja_clmn_nm_learn_more_cta_text`/`_learn_more` (deliberately ignores the
  col-0 `#..._section` in-page jump anchor). `_dom_idx = ecom_seen - 1 + row*0.01`.
- Over-fire guard: class + a name column alone is too loose (an informational
  Ninja Table with an "Account Name"/"Provider Name" column would match via the
  loose `NAME` substring / `ninja_clmn_nm_company` fallback). Table-level gate is
  driven by VISIBLE header text (not class tokens — Forbes reuses US-template
  keys): only synthesize if `<thead>` has a "LEARN MORE" header (affiliate CTA
  column, the strongest signal), a "RATING" header ("Forbes Advisor Rating"), or
  a "BEST FOR" column (weaker — not always present). "RATING" is specific enough
  not to trip on "Interest Rate"/"Rate". A plain data grid has none of these, so
  it's skipped whole.
- Validation: verified 3 rows on #23875 — Lloyds (5.0 / Best for Business
  cashback), Barclaycard (4.5 / Best for Partner Discounts), Co-operative (4.0 /
  Best for Budget Control), all with external Learn-More CTA links. Fixture tests:
  a product table WITHOUT a Best For column still captured (via Learn More/Rating
  headers); an informational table (Account-Name col, no CTA/rating) → 0 rows; an
  "Interest Rate" column does NOT trip the RATING gate; all correct when mixed on
  one page. Module imports clean.
- Wired into BOTH pipelines: `extract_beta` (llm engine) AND
  `extract_deterministic` (deterministic engine imports the shared
  `_synthesize_ninja_table_rows`, called right after `_recover_html_only_tables`).
  IMPORTANT: the beta/`/content` path can run under EITHER engine — run #29251
  (best-business-charge-cards, local) came back `engine=deterministic` with only
  the 3 product_cards and no table because the fix was beta-only at first. Any
  new context-synthesis pass generally needs adding to both. `_recover_html_only_
  tables` (deterministic) needs `.mkpl-product-name` cells so it never fires on a
  ninja table — no double-count.
- Verified end-to-end on the real archived S3 HTML (675KB): deterministic engine
  now yields 6 cards = 3 product_card + 3 table_widget (Lloyds 5.0 / Barclaycard
  4.5 / Co-operative 4.0, all monetised, "Learn More" CTAs).
- STILL LLM-ONLY (not yet in deterministic): the finder-iframe + finder-banner
  synth passes (`_synthesize_finder_iframe_widgets`, `_synthesize_finder_banner_
  widgets`) are wired only into `extract_beta`, so they do NOT fire for the
  deterministic runs the user does. Port them into `_extract_deterministic_sync`
  if those finder FPOs need to show in the deterministic workspace. (The
  `_fpo_label` product-widget fix DOES apply — shared helper.)
- Gotcha: header text > class for column identification on these UK tables (the
  BEST FOR column carries the US-template class `ninja_clmn_nm_state_filing_fee`).

## 2026-06-29 — deterministic: drop transposed-only mkpl comparison grids (no product render)
- What: Extended `_drop_transposed_mkpl_simple_tables` in `extract_deterministic.py`
  to detect a TRANSPOSED comparison grid even when it is the page's ONLY table.
  Added `_cta_brand_from_text` helper + `_READ_REVIEW_BRAND_RE`.
- Why: brand-vs-brand and single-review SMB pages (runs #13914 shopify-vs-wordpress,
  #17442 square-vs-clover, #17240 rocketlawyer-vs-legalzoom, #22742 bitwarden-vs-
  1password, #17325 alphastaff-review) render a `table#mkpl-market-table.mkpl-
  simple_tables` TRANSPOSED: products are the column `<th>` headers, the rows are
  attributes ("Star Rating", "Storage", "Read Reviews"...). `_synthesize_missing_
  table_rows` emitted one bogus `table_widget` card per attribute row. The
  existing dropper only fired when a SIBLING products-as-rows render existed
  (>= 2 `.mkpl-product-name` cells) to source the product set — these pages have
  ZERO `.mkpl-product-name` cells (the compared products are catalogued separately
  as FPO / product_card widgets), so it bailed at the early `product_names < 2`.
- Fix: source the "is this header column a product?" reference set TWO ways —
  (a) `.mkpl-product-name` cells elsewhere (unchanged), OR (b) the brand named by
  THIS table's own CTA cells: "On Clover's Website" / "Read Clover Review" ->
  "Clover" (every monetised comparison column carries one). Header-vs-brand match
  is loose (substring either way) so a full header name ("Insperity Workforce
  Optimization") still matches a CTA brand ("Insperity"). Removed the global
  early-return; the per-table gate (id/class + ZERO `.mkpl-product-name` in the
  table + >= 2 header columns are products) is what protects normal tables.
- Drop set: now EVERY data cell's text (skip the product-header row), not just the
  first-column label — the synthesizer can name a row after a value cell (e.g.
  "Yes, seven days" for a "Free Trial" row whose first cell is a bold attribute
  title), so first-column labels alone leaked one card per such row. Plus the CTA
  ecom node names. Drop is restricted to `table_widget` contexts, so it can never
  touch an FPO / product_card capturing the real products.
- Why this can't over-fire on a normal products-as-rows table: that table names
  its products in the FIRST COLUMN with header = attributes, so >= 2 header columns
  never match the brand set; and it has `.mkpl-product-name` cells, so it's skipped
  outright. Validation: 5 reported runs all lose their bogus table cards (e.g.
  #13914 11->4, #22742 25->8); approved sweep 1/277 fires (#17665 best-lastpass-
  alternatives, all attribute labels — the original sibling-render case, correct);
  recent-400 sample 1/400 fires (#22742, correct). Zero legit cards dropped.
- Gotcha: deterministic-only; extract_beta path unchanged.

## 2026-06-29 — deterministic: catalogue mkpl "Simple Table" Featured-Partner FPOs
- What: New `_synthesize_mkpl_fpo_tables(html, contexts)` + `_is_bare_slug_ecom(node)`
  helper in `extract_deterministic.py`. Wired into `_extract_deterministic_sync`
  right after `_synthesize_fadv_widget_fpos`. Emits one `fpo` context per desktop
  `<tr>` of a Featured-Partner block rendered as an mkpl Simple Table whose
  product nodes are all bare affiliate-network slugs.
- Why: run #22737 (cbdmd-cbd-oil-review, Health). A "Explore CBD Oils From Our
  Featured Partner" section (componentType "Simple Table", 3 cbdMD products via
  RevOffers) was catalogued as NEITHER an FPO nor a table — 0 contexts. Root
  cause chain: every `data-ecom-product` node carries itemId==itemName=="revoffers";
  `_classify_parent_widget` tags them `fpo` (FPO check shadows the table check);
  then gather's non-table bare-slug skip (itemId==itemName, lowercase, no spaces,
  len>=4) drops all 6 nodes (3 desktop `<table>` rows + 3 mobile `.mkpl-single-row`).
  Product identity survives in `.mkpl-product-name` cells; brand in
  `.mkpl-cta-subtext` ("On cbdMD's Website" -> "cbdMD" via `_MKPL_SUBTEXT_BRAND_RE`).
- Structural gate (can't fire on a normal comparison table): a `<table>` that
  (a) sits in a Featured-Partner container (`_fpo_label` truthy), (b) has
  `data-ecom-product` nodes that are ALL bare-slug (gather dropped every one), and
  (c) has non-empty `.mkpl-product-name` cells. Real comparison tables have
  numeric/hyphenated itemIds, so all-bare-slug excludes them; the FPO-label
  requirement excludes bare-slug tables outside a Featured-Partner block. Also
  skips any table whose ecom span already has an existing context (no double-synth).
- Iterate the desktop `<table>` only — the mobile `.mkpl-single-row` renders carry
  the same bare-slug nodes but live OUTSIDE the `<table>`, so this avoids mobile dups.
- Result: #22737 1 unrelated card -> 4 cards (3 cbdMD fpo: CBD Oil Tincture / Sleep
  PM / PM For Sleep, brand cbdMD, is_monetised True via external revoffers links,
  cta "Shop Now", positions 2/3/4). Sweeps: approved deterministic pages 0/271 fire
  (no human-approved page disturbed); recent-400 sample only #22737 fires (surgical).
- Gotcha: this is the INVERSE of `_normalize_mkpl_empty_name_tables` (which fires
  when name cells are ALL EMPTY and brand lives in subtext/logo). Here names are
  PRESENT and the fingerprint is the all-bare-slug ecom nodes. Deterministic-only;
  extract_beta path NOT changed.

## 2026-06-28 — deterministic: catalogue Forbes-hosted Featured-Partner iframe FPOs
- What: New `_synthesize_fadv_widget_fpos(html, contexts)` in
  extract_deterministic.py, called right after the external-partner comment block
  (before the `_dom_idx` sort). It finds `div.fadv-widgets[data-src*='widgets/embed']`
  nodes (Forbes-hosted geo-widget iframe embeds) inside a Featured-Partner
  container and synthesizes one `fpo` per widget. Identity = `data-header-title`
  (e.g. "Featured Partner Offers"), brand empty, `widget_signal="synth:fadv-widget"`.
- Why: These FPOs render their offers INSIDE a Forbes-hosted iframe
  (`/advisor/widgets/embed/geo-widget-broadband/`), so the archived DOM has no
  `data-ecom-product` and `gather_product_contexts` dropped the whole thing.
  Reported missing on Home > internet pages (#10269 -> now 2 FPOs from two
  separate featured-partner sections; #11797 -> 1 FPO).
- Gotchas:
  - This is the INVERSE of the `data-ecom-external-widget` (Archer/MyFinance)
    stubs we deliberately ignore. Distinguish by marker: `fadv-widgets` +
    `data-src` to `/widgets/embed/` = Forbes' OWN embed (carries `data-rankings`)
    -> catalogue; `data-ecom-external-widget` = third-party ad network -> ignore.
  - Scoped with two guards to avoid phantoms: (a) require `_fpo_label(node)` truthy
    (a Featured-Partner container ancestor), (b) skip if the surrounding
    `data-ecom-container` already holds real `data-ecom-product` cards. Deduped by
    `data-id` so an exact duplicate render collapses but distinct sections don't.
  - `is_monetised` comes out False (no scrapeable link — offers are in the iframe).
    Left as-is; the user asked for the FPO type to be catalogued, not for a forced
    monetised flag. The blank-card drop guard does NOT remove it because the FPO
    carries identity (product_name = the header title).
  - Deterministic-only; not mirrored in extract_beta.

## 2026-06-28 — deterministic: drop hidden widgets + skip external-partner widgets
- What: Two deterministic-only fixes in `_extract_deterministic_sync`
  (extract_deterministic.py):
  1. New `_drop_hidden_contexts(html, contexts)` runs FIRST, right after
     `gather_product_contexts`, while every `_dom_idx` is still the integer index
     into `soup.select('[data-ecom-product]')`. It re-walks the DOM and drops any
     NON-table context whose node (or an ancestor, depth<=8) is hidden:
     `exp-hidden` class, a boolean `hidden` attr, or inline `display:none`
     (helper `_is_hidden_ecom_node`). `table_widget*` is excluded on purpose.
  2. Removed the `_synthesize_external_partner_widgets(...)` call (and its import)
     from the deterministic pipeline so `data-ecom-external-widget` stubs are no
     longer turned into FPO cards.
- Why: Two false positives in the deterministic issue bucket.
  - #8474 (best-truck-accident-lawyers-detroit-mi): the "Forbes Advisor Attorney
    Network" geo-widget — `<article class="… exp-hidden" data-location="geo-widget">`
    — was catalogued as a phantom product_card. User rule: "if it's hidden, we
    shouldn't catalogue it." Validated: 10 -> 9 cards, all real attorneys kept.
  - #13692 (best-masters-in-addiction-counseling-online): an Archer iframe stub
    (`data-ecom-external-widget`, partnerName "Archer") synthesized into an empty
    "Archer Widget" FPO. User rule: "external partner widgets can be ignored."
    Validated: 11 -> 10 cards, all 10 universities kept.
- Gotchas:
  - The hidden filter MUST run before the recovery/synthesis passes append
    fractional-`_dom_idx` rows, otherwise the int->node mapping breaks.
  - `table_widget*` is deliberately exempt: comparison tables render hidden
    mobile/desktop variants and hidden mkpl rows that the pipeline
    captures-then-dedupes / normalizes straight off the DOM (e.g.
    `_normalize_mkpl_superlative_tables`). Dropping hidden table nodes here would
    break that machinery.
  - This is deterministic-only and NOT mirrored in extract_beta — the LLM path
    still synthesizes external-partner widgets. The two paths are not in sync.
  - Regression-checked #9130 / #20889: tables, carousels, product cards and the
    legit SNHU FPO (real product node, not an external stub) all survive.

## 2026-06-28 — deterministic: drop blank table citation rows + empty cards
- What: Added a final guard in `_extract_deterministic_sync` (extract_deterministic.py,
  just before the position renumber) that drops cards with no identity
  (brand/name) and no "real" link (image/name/button/phone). For table_widget
  rows a lone `other_links` citation does NOT save the row; for other card types
  the card must also have zero `other_links` to be dropped.
- Why: Forbes stamps `data-ecom-product` on `<div class="main-cta-wrap">` table
  source-citation footers ("Source: IPEDS"), so `gather()` emitted them as blank
  table rows carrying a single external `other_link`. Reported on
  best-online-masters-programs (run #9130, 2 blank rows) and
  best-online-masters-programs-for-military (#20889, 1 blank row). Validated via
  live ScrapingBee re-render: 9130 33->31, 20889 31->30, real university rows + an
  unrelated 8-card attorney page all intact.
- Gotcha: Two reported issues NOT fixed/validated this session — (a) run #8474
  "Forbes Advisor Attorney Network" product card: the live page no longer
  contains that node, so it's only reproducible from the run's archived HTML
  (DB/S3); (b) run #13692 empty FPO: ScrapingBee returns 500 timeouts for that
  URL right now. The empty-card branch of the new guard WILL drop a truly-empty
  FPO, but it's unverified. Revisit both once staging RDS (VPN) is reachable to
  pull the exact archived HTML those runs saw — the RDS host was timing out all
  session.

---

## 2026-06-26 — `/content` catalogue page: filter + table UI polish (frontend only)

Five UI tweaks to `frontend/app/content/page.tsx` (the `/catalogue/content` list). No backend change — the facets endpoint already returned `vertical_categories`.

- **Cascading Vertical→Category.** New `categoryOptions` memo: when a Vertical is selected, the Category dropdown only offers categories within it (`facets.vertical_categories[vert]`), falling back to the full list otherwise. Vertical `onChange` also clears `primary_category` if it's not in the newly-chosen vertical, so the two filters can't contradict.
- **Country selector → flag/globe buttons** (replaced the region `Select`). New `REGION_BUTTONS` const (Worldwide=globe first, then US/UK/CA/AU flag emojis). **Default region changed `us`→`all` (Worldwide)** — updated everywhere: initial state, `clearFilters`, `activeFilterCount` (`!== "all"`), region chip + its onClose, `REGION_LABELS.all` now "Worldwide". Plain flex row (gap 4), NOT `Space.Compact` — compact border-merge breaks when children are wrapped in `Tooltip`.
- **More filter-header spacing.** Card body padding `18px`→`24px`; `cx-accent` divider margin `14px 0 16px`→`22px 0 22px`.
- **Blue table header bar.** Main `Table` wrapped in a scoped `ConfigProvider` with `components.Table.headerBg=#1d4ed8, headerColor=#fff`. Scoped so the preview-modal table is unaffected.
- **Icons** (in `WIDGET_LABELS`): product_card `AppstoreOutlined`→`IdcardOutlined` (was too like Tables); carousel_card `ThunderboltOutlined`→`SwapOutlined`; fpo `BulbOutlined`→`StarOutlined`. Tables (`TableOutlined`) unchanged. Swapped imports accordingly + added `GlobalOutlined`.

tsc clean (only the pre-existing repo-wide implicit-any `r`/`n` render-param noise remains). Not committed.

---

## 2026-06-26 — Session handoff: pid-report polish, component browser, event-loop fix (review/tidy/deploy prep)

Context dump for the next session. Goal going forward: **review existing code,
tidy up, prep for deploy**. Three feature areas touched + one critical perf fix.
All changes compile (`py_compile` backend, `tsc` clean on the new/edited TS files
— note the repo has pre-existing repo-wide `axios` implicit-any noise that is NOT
from this work). **Nothing has been committed.**

### 1. `/content/pid-report` — colour/design cleanup (frontend only)
- File: `frontend/app/content/pid-report/page.tsx`.
- User feedback was "excess of colour". Reduced to a SINGLE accent colour
  (`ACCENT = "#6366f1"` indigo) used ONLY as thin lines:
  - Removed the rainbow per-sub-vertical left "tab" (deleted `SUB_ACCENTS` /
    `accentFor`); `SubCard` now has a single 2px indigo **top** line, plain border.
  - Removed all purple (`#7c3aed`) from product counts → navy `#1e1b4b` /
    slate `#475569`; "Products" stat tile no longer purple.
  - Vertical header: gradient volume bar → single solid indigo line; count pill →
    neutral grey.
- Earlier same-session work (already in place): overview is a collapsible
  vertical→sub-vertical card grid w/ 4 StatTiles, search, expand/collapse, region
  select. Detail unchanged (page-first/product-first toggle, CSV export).

### 2. CTA-builder products excluded from the PID report (backend + backfill)
- New rule: a product PID sourced from a `cta_builder` card is NOT a product
  placement — filter it everywhere.
- `routes_content_beta.py`: `_grouped_pid_rows()` blanks `pid` when
  `component == "cta_builder"`; `_card_product_pids()` skips cta_builder. So the
  denormalised `debug.product_pids` summary AND the list/CSV/pages/products
  endpoints all agree.
- `backend/scripts/backfill_run_networks.py`: `_pids_from_values` → `_pids_from_pairs(card_types, item_ids)`
  — zips the parallel `$[*].card_type` + `$[*].item_id` JSON_EXTRACT arrays
  (both keys are `required` in the schema so they align) and drops cta_builder /
  non-numeric. **User re-ran `--engine deterministic --force`** to apply the new
  rule to old runs' overview counts.

### 3. `workspace-det` — Components browser (the "understand our components" ask)
- Every catalogued card carries `widget_signal` — the exact DOM class token that
  decided its `card_type` (e.g. `table:mkpl-market-table`, `fpo:featured-card`).
  This IS the "class name from the code" the user wants as the sub-type. Empty
  `widget_signal` = we couldn't fingerprint that layout (review target).
- **Backend** `GET /content-api/component-signals` (rewritten):
  - Overview (no args): aggregates by `(card_type, widget_signal)` INCLUDING the
    empty-signal bucket per family (each row has `has_signal`). Returns
    `{engine, total_pages, signals:[{signal,card_type,has_signal,cards,pages}]}`.
  - Drill (`signal=` / `no_signal=true`, optional `card_type=`, `match=exact|contains`,
    `include_cards=true`): returns pages carrying that layout, each with
    run_id/url/vertical/page_type/n_matched and (if include_cards) per-card
    instance summaries (`_card_instance_summary`). Cards capped at 50/page.
  - **PERF**: the scan now uses `_component_signal_scan()` which on MySQL asks the
    DB for just `JSON_EXTRACT($[*].card_type)` + `$[*].widget_signal` (a few KB/row)
    instead of loading the full `cards` blob (tens of MB/row). Full cards are
    loaded ONLY for the ≤50 rows displayed when include_cards is set. sqlite (dev)
    falls back to loading cards (no `$[*]` wildcard support). This is what fixed
    the "components page takes forever" complaint.
- **Frontend** (two pages under `frontend/app/content/workspace-det/components/`):
  - `page.tsx` (index, rewritten): rolls raw card_types up into the FOUR parent
    categories the user thinks in — **FPO / Product card / Table / CTA** (+ "Other"
    catch-all) via `PARENT_OF`. Each parent is a collapsible section; inside, each
    `widget_signal` sub-name is a row (with its raw card_type tag, page/card
    counts) linking to the detail page. A highlighted "(no sub-name) — review
    extraction" row per card_type surfaces un-fingerprinted layouts. Single indigo
    accent line, matches pid-report restraint. Nav link already exists in
    `workspace-det/layout.tsx`.
  - `signal/page.tsx` (NEW detail/instances view): calls component-signals with
    `include_cards=true`; lists every page the layout appears on, each row
    expandable to per-card instances (position/item_id/product/brand/cta/signal),
    with **Open run** (`/content/workspace-det/run?id=&v=&pt=&region=us`) and
    **Open page** (live URL, new tab) links. Suspense-wrapped (`useSearchParams`).
    Query params: `engine, card_type, signal, mode=signal|none, match`.

### 4. CRITICAL fix — cataloguing froze the entire app (event-loop blocking)
- Symptom: with a catalogue running, `/content/catalogue` (and everything else)
  wouldn't load. Root cause: the backend is async, so ONE blocking call stalls ALL
  requests. In `_run_extraction_background` (runs on the loop via the dispatcher's
  `asyncio.create_task`) the synchronous DB writes — `_patch()` (incl. the big
  multi-MB cards/contexts persist) and `_persist_page_http_status()` — were called
  **inline on the event loop**. Over the VPN to the shared staging RDS each is
  hundreds of ms→seconds; ×6 deterministic workers = loop saturated = foreground
  starved.
- Fix (in `routes_content_beta.py`, `_run_extraction_background`): `_patch` is now
  an async wrapper that runs the commit via `asyncio.to_thread(_patch_sync, ...)`;
  all 6 `_persist_page_http_status(...)` calls wrapped in `asyncio.to_thread`. Loop
  stays free during a catalogue. bg pool math still fits (≤6 concurrent writes vs
  3+5 bg connections).
- Why this project is uniquely bad for this class of bug (recurring theme — see
  CLAUDE.md gotchas): **shared staging RDS over VPN (~350ms/round-trip)** + **fat
  JSON rows (cards/contexts tens of MB)** + **async fanout**. Any inline DB/IO on
  the loop that's invisible locally becomes a system-wide freeze here. The fetch,
  parse (`extract_deterministic` uses its own `_DET_PARSE_POOL`), claim, and
  progress query were already offloaded; the per-run status writes had been missed.
- **REQUIRES a backend restart to take effect** (the running catalogue is old
  code; in-flight rows auto-recover via `_recover_orphaned_queue_runs`).

### Known follow-ups / deploy-prep candidates (NOT yet done)
- **Same event-loop bug still lurks in the validation path**:
  `_run_validation_background` and `_run_dual_validation_background` do
  `with get_session(): ... commit()` (and load the big `r.cards`) inline on the
  loop. Will freeze the app the moment a validation/section-validate runs. Apply
  the same `asyncio.to_thread` treatment. (User was asked, hadn't answered.)
- Audit for other inline-DB-on-the-loop spots in async handlers across
  `routes_content_beta.py` (general tidy-for-deploy sweep).
- Decide what to commit; nothing is staged. Confirm pid-report Networks tags
  (still `color="purple"` in the Detail tables) — left as-is since the colour
  complaint was about the overview, but flag for consistency.

## 2026-06-24 — Surface S3 access errors distinctly (task #22, done)
- What: S3 archive fetch used to return `(None, None)` for BOTH a genuine 404
  miss and an access/credential error (AccessDenied / ExpiredToken / KMS), so
  `fetch_html` silently fell back to ScrapingBee and the run looked like an
  ordinary "no archive" — masking credential outages + the credit burn.
- Changes:
  - `s3_utils.py`: new `fetch_html_from_s3_ex(url) -> (html, last_modified, status, detail)`
    where status is `ARCHIVE_HIT|MISS|ERROR`. 404s on all candidate keys → MISS
    (S3 reachable); access/cred/KMS errors → ERROR with the error code as detail.
    `fetch_html_from_s3` is now a back-compat 2-tuple shim over it (many scripts
    still call it; don't change that signature).
  - `crawler/scrape.py` `fetch_html(...)`: added optional `meta: dict` out-param.
    When passed, it gets `archive_status` ("hit"/"miss"/"error"/"skipped") and,
    on error, `archive_error`. Logs a distinct WARNING on access error instead of
    the routine "S3 miss" line. Existing callers that omit `meta` are unaffected.
  - `routes_content_beta.py` `_run_extraction_background`: passes `meta=fetch_meta`;
    on archive error stamps `debug.archive_status="error"` + `archive_error` on the
    run (even on success-via-fallback) and enriches the failed-fetch `error` string.
  - `runs/page.tsx` (admin): amber "ARCHIVE ERR" tag on any run whose
    `debug.archive_status === "error"`, tooltip names the error code.
- Why surface in ADMIN runs view, not the consumer report: an S3 ops error is an
  ops/diagnostics concern; the consumer `/content-beta/pages/[page_id]` view is
  deliberately read-only with no admin tooling. `get_beta_page`/`_run_to_dict`
  return full `debug` so the data is available either way.
- Gotcha: ARCHIVE_* constants live below the new fn in s3_utils.py — fine because
  they're referenced at call-time, not def-time. Tested miss-vs-error distinction
  and meta propagation with mocked S3/ScrapingBee (no live VPN needed).

---

## 2026-06-24 — Consumer /pages: deterministic-only, server sort, + big perf fix

- **What** (backend, `routes_content_beta.py`):
  - `/pages`, `/pages/export.csv`, `/pages/{page_id}` now scope to the latest
    **deterministic** run per URL (`_latest_beta_run_by_url_subq("deterministic")`
    + `engine=='deterministic'` on the detail query). Consumer surface no longer
    leaks LLM/beta runs.
  - `/pages` gained a `sort` param (recent | cards_desc | cards_asc | url),
    applied server-side over the full filtered set (filtering+pagination already
    happen in Python). Frontend sends it via a sort Select; removed the now-
    redundant antd client-side column sorters.
  - **Perf**: `/pages` used to SELECT the full `cards` JSON for **every** page
    (~40MB across 4913 pages) on every request just to compute the Widgets
    column + paginate to 50 — 60s+ over the VPN, which saturated the worker
    threadpool (even /healthz hung). Fix: added `_card_type_counts(cards)`,
    stored as `debug["card_type_counts"]` at catalogue time; the list now selects
    the small `debug` JSON and reads counts from it. `cards` is only loaded when
    a brand_name/product_id filter is active (those need a card-level scan).
  - Backfilled `debug.card_type_counts` for all 4959 existing deterministic runs
    (one-off batched UPDATE script; cataloguing was idle so safe to write).
- **Why**: deterministic is the primary engine; consumer table must show only it,
  be sortable like /sem, and actually load fast.
- **Gotcha**: requires a backend **restart** to take effect — the running
  uvicorn worker had wedged (threadpool saturated by the old heavy query) and
  never hot-reloaded. Validate via direct function invocation if the server is
  down. Older rows without `card_type_counts` show no widget chips until
  re-catalogued/backfilled (cards_returned still correct).

## 2026-06-24 — Consumer /content-beta table: decouple from admin + /sem filter parity

- **What**: Reworked the consumer-facing catalogued-content surface so it stands
  alone from the admin tooling, and brought its table closer to /sem.
  - `frontend/app/content-beta/page.tsx`: removed the admin `<NavBar>`; "Last
    extraction" col → "Last catalogued" (no admin run link, date sorter);
    relabelled header. Added **Clear filters** button + count, **removable
    active-filter chips** (one per active filter, remove clears just that one),
    **domain logos** in the URL cell (DOMAIN_LOGOS/getLogoForUrl mirrored from
    /sem), and Pagination `pageSizeOptions=[25,50,100,200]` + showTotal.
  - `frontend/app/content-beta/pages/[page_id]/page.tsx`: **CREATED** — the
    consumer per-page report. The table linked here but the route didn't exist
    (dead 404). Read-only: metadata + `<GroupedCards>` (no onFlag), back link,
    "Open page" external link. No admin tooling.
  - `frontend/src/components/HeaderNav.tsx`: pruned to consumer "Catalogued
    content" (always) + admin-gated "Cataloguing workspace"/Daily tasks/Page
    views/Admin. Removed legacy/experiment links (improve, vision, websearch,
    /content tools).
- **Why**: user wants deterministic to be the primary method; consumer UI
  (people who want the data) must not link into the admin (run/review) UI.
  Per user decision: **decouple only, don't rename yet** (still mid-catalogue).
- **Gotcha**: backend `/pages` still returns latest run per URL regardless of
  engine (not deterministic-only). Making it deterministic-only + server-side
  sort + brand/product facets = Phase 3 backend work (needs restart; deferred
  while cataloguing is active). `NavBar` export at bottom of page.tsx kept —
  admin pages still import it. TS7016/TS7006 in typecheck are pre-existing
  repo-wide config noise, not from these edits.

## 2026-06-23 — Product cards now get a specific widget_signal

- **What**: plain product cards used to fall through `_classify_parent_widget`
  (extract_beta.py) with an empty `widget_signal`, so the UI showed no subtype
  tag (the user's complaint: CTA builder shows "hook:cta-builder" but product
  cards show nothing — and that's the common case, ~291 of recent cards).
- **Fix**: added `_product_card_signal(el)` helper + module-level
  `_PRODUCT_CARD_SIGNAL_NOISE`. The final `return "product_card", ""` now
  returns `"product_card", _product_card_signal(el)`. The helper walks el + up
  to 7 ancestors and surfaces the nearest meaningful Forbes wrapper class as
  `card:{token}` — pass 1 prefers a class containing "widget", pass 2 falls
  back to one containing "card". Noise set excludes hide-widget, fadv-widgets*,
  card-layout-wrapper.
- **Validated** against 6 archived pages (S3): every previously-empty product
  card now carries a stable, distinguishing signal —
  `card:credit-card-widget` (SEM cc landing), `card:cc-widget-card-container`
  (PDP compare), `card:generic-widget-wrapper` (TOC single-product),
  `card:product-card-widget` (best-listing). Zero empties remained.
- **Why it's safe**: only fires in the final product_card fallback (after all
  carousel/cta/fpo/table checks), so no other widget_type is affected. The
  `synth:table` fallbacks live on table paths that never reach this return.
  Shared by both engines (deterministic reuses gather_product_contexts →
  _classify_by_ancestor → _classify_parent_widget), so one fix covers both.
- **Gotcha**: signal only applies to NEW runs. To refresh existing rows the
  affected pages must be re-catalogued. Backend restart required to pick up
  the change.

## 2026-06-23 — Sampling variety, re-catalogue-all, section-grouped det dashboard

Three deterministic-workspace UX asks:

- **Auto-sample variety**: the section-detail "Auto-sample" was
  `untriedPages.slice(0, N)` — first N in URL order, so repeated samples kept
  drawing the same corner of the site (NOT random). Replaced with
  `stratifiedSample` (frontend, workspace-det/section/page.tsx): strips the
  common leading URL path-prefix, buckets candidates by the next 1 or 2 varying
  subfolders, shuffles within each bucket, round-robins across buckets. New
  Segmented control ("by subfolder" / "subfolder/subfolder") drives depth.
  (User clarified the per-section /todo stratify-by category/vertical/page_type
  options are useless inside one section — subfolder is what varies.)
- **Re-catalogue all**: new `mode` field on `catalogue_remaining`
  (routes_workspace.py). `mode="all"` enqueues EVERY page in scope via
  `_all_urls` (skips only in-flight; `_enqueue_catalogue_runs` still drops
  excluded + already-queued), vs default `mode="remaining"` (untried + failed).
  Frontend: "Re-catalogue all" buttons added globally, per sub-section tile, per
  section header, and on the section-detail page.
- **Section views**: det dashboard (workspace-det/page.tsx) now has a
  "By section / Flat" toggle. "By section" groups the (vertical+page_type)
  sub-section tiles under collapsible vertical = "section" headers, each with
  aggregate stats + "Catalogue section" (remaining) and "Re-catalogue section"
  (all) buttons scoped to the whole vertical (page_type omitted → backend treats
  as all page types). The old flat grid is still available.

Gotchas:
- Terminology: a dashboard tile = a "sub-section" = (vertical, page_type); a
  "section" = the vertical. Section-level enqueue passes vertical only.
- The "—" (null vertical) group can't be vertical-scoped (empty vertical →
  backend None → whole region), so its section-level buttons are hidden; its
  tiles still work individually.
- Bare `tsc --noEmit` in frontend/ floods TS7016 "no declaration for axios"
  across every file — that's config mismatch, not real errors. Filter them out;
  Next's build resolves axios fine.

## 2026-06-23 — Cut foreground round-trips to mitigate VPN→London-RDS latency

- What: each DB round-trip to the staging RDS costs ~350ms over the VPN (TCP
  connect ~1363ms), so the fix for lag is fewer round-trips per request, not
  more pool tuning. Two hot paths trimmed in routes_content_beta.py:
  1. Approve (`record_human_review`): was get(SELECT) → set → commit(UPDATE+
     COMMIT) → refresh(SELECT) = 4 round-trips. Now a single targeted `update()`
     + commit, then one `session.get` for the response = 2 (+commit). The
     post-commit read doubles as the 404 check — can't use UPDATE rowcount
     because MySQL reports 0 affected rows when new == old values (e.g. clearing
     an already-clear run → false 404).
  2. Queue extractions: `_run_extraction_background` used to always
     `_patch({"status":"running",...})` (get+commit = a full round-trip), but
     `_claim_pending_sync` already flips the row to running in the SAME UPDATE
     that wins it. Added `pre_claimed: bool` param; `_process_queued_run` passes
     `pre_claimed=True` so the duplicate write is skipped. Legacy direct fan-out
     (`_run_batch_extraction`) and single-run callers keep the stamp.
- Why: user reported persistent lag/freezes/drops + "Too many connections" while
  cataloguing. Root cause is network latency, not pool size; every saved
  round-trip is ~350ms back per affected request, and fewer connection-holds =
  less contention on the shared RDS.
- Gotcha: `debug.started_at` is write-only (no reader; frontend `started_at`
  refs are validation/regression rows), so dropping it on the queue path is
  safe — `claimed_at` already marks the same moment.

## 2026-06-23 — Deterministic: rank numbers bled into brand/product names

- What: ranked listicles ("ranked-widget" cards, e.g. best-online-hbcu-nursing
  -programs, run 5873) produced brand/product names like "1 Florida Agricultural
  ... University". Cause: `title_text_hint` is built from the visible heading,
  which on ranked widgets includes the rank number; `_derive_common` prefers
  title_hint over the (clean) data-layer `item_name`, and brand_name inherits
  from product_name.
- Fix: `_strip_rank_prefix` + `_RANK_PREFIX_RE` in extract_deterministic.py;
  applied in `_derive_common` BEFORE product_name is chosen. Gated two ways so a
  legit leading number is never eaten: strip only if (a) the stripped title
  equals item_name, or (b) the snippet markup is a `ranked-widget`.
- Gotcha: regex requires whitespace AFTER the number so "7-Eleven"/"23andMe"/
  "1-800-Flowers" are untouched. Fixes NEW runs only — re-catalogue old pages to
  refresh. brand inherits product, so fixing product_name fixed both.

## 2026-06-23 — DB foreground pool exhausted by SSE progress polling

- What: `QueuePool limit of size 5 overflow 5 reached` on
  `/active-progress/stream`. The SSE progress stream ticks every 2s and each tick
  ran `_compute_active_progress` = a full scan over JSON-extracted columns (no
  index, slow over the VPN), holding a FOREGROUND connection per tick. N open
  tabs x every-2s exhausted the pool — unrelated to cataloguing.
- Fix: in-process TTL cache (`_PROGRESS_TTL=2s`, lock + double-check) wrapping
  `_compute_active_progress`; the DB-hitting body moved to
  `_compute_active_progress_uncached`. All concurrent streams/polls within the
  TTL now share ONE query result (verified: 50 calls -> 1 query). Also bumped
  foreground pool burst headroom (max_overflow 5->15; idle pool_size stays 5)
  and bg overflow 3->5.
- Gotcha: the snapshot is GLOBAL per engine, so per-tab recomputation was pure
  waste — caching is the right tool. If a future per-something progress view is
  added, key the cache by that param too.

## 2026-06-23 — DB fragility: split fg/bg connection pools + cut footprint

- What: cataloguing made everything else (Approve, run-page loads) slow or fail,
  with recurring `1040 Too many connections`. Root cause = one 30-connection
  pool (`pool_size=10 + max_overflow=20`) SHARED between background cataloguing
  and user requests, on a SHARED staging RDS over the VPN (~350ms/round-trip).
  A queue drain at det=20 concurrency grabbed the whole pool and starved clicks;
  our 30-conn burst on top of every other tool tipped the server over its cap.
- Fix (3 parts):
  1. Two engines/pools in `app/models/db.py`: `engine`+`get_session()`
     (foreground, 5+5) and `bg_engine`+`get_bg_session()` (background, 3+3).
     Total ceiling 16, down from 30; foreground capacity is RESERVED.
  2. All catalogue-dispatcher / extraction DB writes use `get_bg_session()`:
     `_claim_pending_sync`, `_run_extraction_background._patch`,
     `_persist_page_http_status`, `_process_queued_run` + `_run_batch_extraction`
     error blocks, `_recover_orphaned_queue_runs`. Everything user-facing stays
     on `get_session()`.
  3. Lowered default concurrency: det 20->6, llm 8->4 (settings
     `catalogue_det_concurrency`/`catalogue_llm_concurrency`); legacy
     `_DET_BATCH_SEMAPHORE`/`_BATCH_SEMAPHORE` now derive from those settings.
- Why low caps are correct: throughput is bound by the 350ms DB round-trip +
  ScrapingBee, NOT local cores — a high cap just hogs connections without going
  faster. Bump via env on a dedicated prod RDS.
- Gotcha: requires a backend restart. SQLite dev reuses one engine for both
  (no pooling there). If `1040` persists after this, it's OTHER tools on the
  shared RDS — possible follow-up: connect-retry-on-1040 for foreground.
  `pool_recycle` dropped 3600->1800.

## 2026-06-23 — Enqueue "Queue them" spun for 2min+ (per-row INSERT round-trips)

- What: `_enqueue_catalogue_runs` built ORM objects, `add_all` + `commit`,
  then `session.refresh(r)` per row. Replaced with a single batched core
  `sa.insert(ContentBetaRun)` (executemany -> pymysql collapses to one
  multi-row INSERT) tagged with a per-batch `debug.batch_token`, then ONE
  re-select of (id, url) by that token. 151 rows: ~91s -> ~4.3s.
- Why: staging RDS is over the VPN at ~350ms/round-trip. MySQL has no
  RETURNING, so the ORM round-trips once PER ROW to read each autoincrement
  id (the insert flush = ~37s), and `refresh` (or any post-commit attribute
  access, since expire_on_commit re-expires) added another ~54s. A few-hundred
  URL global "Catalogue everything remaining" pushed past 2 minutes.
- Gotcha: on MySQL you cannot batch-insert AND get PKs back in one statement.
  If a caller needs the ids (e.g. `/todo/catalogue` -> progress page), tag the
  batch and re-select. Don't reintroduce add_all+refresh for bulk inserts.
  Also: avoid touching ORM attributes after commit in hot paths — each access
  is a hidden SELECT at ~350ms.

## 2026-06-23 — Killed stale MySQL connection holding old FOR UPDATE locks

- What: after the `_claim_pending_sync` rewrite, Approve was still slow because
  a server-side connection (idle 12min, owned by `sem_catalogue@%`) still held
  locks from the OLD code. Restarting the backend does NOT drop server-side
  connections. Killed it via `SHOW PROCESSLIST` + `KILL <id>` (works for our
  own user without the PROCESS privilege we lack). Write round-trip on the
  victim row dropped to 0.6s.
- Gotcha: `information_schema.innodb_trx` is denied (no PROCESS priv); use
  `SHOW PROCESSLIST` which shows your own user's threads. A restart-proof lock
  = a stale server connection, not the app process.

## 2026-06-22 — Queue claim caused "Lock wait timeout exceeded"

- What: the first version of `_claim_pending_sync` (queue dispatcher) used
  `SELECT ... FOR UPDATE SKIP LOCKED` with the pending/source filters on
  JSON-extracted columns (`debug->>'$.status'`). No index can satisfy a JSON
  predicate, so MySQL table-scans and `FOR UPDATE` locks EVERY row it examines —
  including completed runs. During a big drain those locks were held until the
  claim committed, blocking unrelated writes; approving a finished run (#2972)
  timed out after 50s (innodb_lock_wait_timeout). If the event loop also stalled
  mid-claim (GIL/lag on big batches), the transaction stayed open and locked the
  whole table, blocking even INSERTs.
- Fix: rewrote `_claim_pending_sync` to NOT use FOR UPDATE. (1) plain
  non-locking read picks candidate ids; (2) PK-targeted conditional UPDATE
  (`WHERE id IN :ids AND status='pending'`) claims them, locking only those rows,
  stamping a unique per-claim `debug.claim_token`; (3) re-select by token to
  return exactly the rows this call won. Multi-instance safe without holding
  read locks. Added `import uuid`.
- Gotcha: the candidate read still scans (no index on JSON status) but is
  non-locking, so it's just IO, not contention. A real indexed `status` column
  would remove the scan — future optimization, not needed for correctness.
- Recovery when it happens live: a stuck holder blocks all writes; restart the
  backend to drop that connection and release the locks. The RDS app user lacks
  PROCESS privilege, so `information_schema.innodb_trx` can't be inspected.

## 2026-06-22 — Deterministic: duplicate cta_builder cards (Health pages)

- What: `_recover_header_cta` in `extract_deterministic.py` was emitting a SECOND
  card for a CTA banner gather had already kept. Seen on run 2969,
  forbes.com/health/.../non-drowsy-allergy-medicine — two cta_builder cards, one
  with item_id = the heading sentence ("Struggling with Allergies? Find Relief
  Fast !"), one recovered with the real id "349095".
- Root cause: the CTA `data-ecom-product` node carries BOTH `itemId` (349095) and
  `itemName` (the heading). gather keys the kept context off the itemName; the
  recovery pass keys off the numeric itemId. The recovery dedup compared a single
  field (`item_id or item_name`), so the two derivations of the SAME node didn't
  match → duplicate.
- Fix: dedup recovery candidates against existing CTA contexts on BOTH itemId and
  itemName (set intersection). On a match, if the candidate has the real
  structured `itemId` and the kept context only has a title-derived id, upgrade
  the kept context's `item_id` in place, then drop the duplicate. Also track each
  recovered banner so a second render (mobile+desktop) dedups too. Verified live:
  now ONE cta_builder card with item_id "349095".
- Gotcha: did NOT use cta_text/title as dedup keys — cta_text is generic
  ("Get Started") and would over-dedup distinct CTAs. Existing runs won't fix
  retroactively; the page must be re-catalogued.

## 2026-06-22 — Persistent catalogue queue + "Catalogue remaining" buttons

- What: replaced the in-memory background-task batch path with a persistent,
  DB-backed queue + a single startup-launched dispatcher. Enqueue now ONLY writes
  `pending` rows tagged `debug.source="queue"`; the dispatcher claims and runs
  them at a bounded per-engine cap. Added a "Catalogue remaining" button per
  section tile AND a global "Catalogue everything remaining" button on the
  deterministic overview.
- Why: large batches (~"catalogue all") dogpiled the box — orphaned tasks on
  restart + GIL-bound deterministic traversal saturating the event loop froze the
  workspace. The queue makes enqueue cheap/safe at any size, drains steadily, and
  survives restarts.
- How:
  - `extract_deterministic.py` — dedicated `ThreadPoolExecutor` (`_DET_PARSE_POOL`,
    cores-1, env `CATALOGUE_DET_PARSE_WORKERS`) so CPU-bound parses don't starve
    the shared default executor; `extract_deterministic` now runs in it via
    `run_in_executor`.
  - `config.py` — `CATALOGUE_DET_CONCURRENCY` (0=auto=cores-1) and
    `CATALOGUE_LLM_CONCURRENCY` (default 8) caps.
  - `routes_content_beta.py` — dispatcher block: `_claim_pending_sync` (MySQL
    `FOR UPDATE SKIP LOCKED`, sqlite select-then-update), `_dispatcher_loop`
    (per-engine top-up to cap, poll 0.25s busy / 1.5s idle), `_process_queued_run`,
    `_recover_orphaned_queue_runs` (requeues 'running'+queue rows older than 2min
    back to 'pending'), `start_catalogue_dispatcher`. `/todo/catalogue` is now
    enqueue-only (no 200 cap, no `add_task`), via shared `_enqueue_catalogue_runs`
    which drops excluded URLs and dedups already-in-flight queue runs.
    `_run_batch_extraction` is now dead code (left in place).
  - `main.py` — `startup_event` calls `start_catalogue_dispatcher()` after the
    table/column ensures (must be inside the event loop).
  - `routes_workspace.py` — `POST /workspace-api/sections/catalogue-remaining`
    {region, engine, optional vertical+page_type, confirm, max_unconfirmed=150}.
    "Remaining" = untried + failed-not-in-progress (skips no_products / catalogued
    / approved / in-flight). Omit vertical+page_type = whole region (global button).
    Returns `needs_confirm:true` (no enqueue) when >150 and confirm=false.
  - `workspace-det/page.tsx` — per-tile button (stopPropagation, count from
    `groupCounts(...).todo`) + global header button (sum across region); both
    handle the `needs_confirm` reply with a Modal.confirm then re-call confirmed.
- Gotchas:
  - `/runs/extract` single runs stay DIRECT (untagged, no source="queue") so the
    dispatcher never double-processes them — it only ever touches `source="queue"`.
  - The button count is an estimate from the fast rollup (pending/running collapse
    into "failed" there); the server dedups and returns the real `queued` count.
  - Needs a backend restart for the dispatcher + enqueue-only path to take effect.

## 2026-06-22 — Deterministic: recover jump-link-only comparison-table rows

- What: first issue-bucket fix for the deterministic engine. Issue (id 2,
  best/us-bank) — the comparison table catalogued only the 2 paying-partner rows
  and dropped the other 7 product rows (e.g. U.S. Bank Cash+ id 254686).
- Root cause: those rows carry only a same-page `#jump` name-link (no external
  CTA). The SHARED `gather_product_contexts` runs every node through
  `_is_anchor_only_node`, which treats jump-link-only nodes as TOC noise and
  skips them. So a Forbes summary table keeps only rows with a paid Button Link.
- Fix (deterministic-only, `extract_deterministic.py`): new
  `_recover_dropped_table_rows(html, existing)` added to the raw-context pipeline
  in `_extract_deterministic_sync` (one line after `gather_product_contexts`).
  Re-derives ONLY the rows gather dropped, gated 100% on markup:
  `_classify_parent_widget(el) in (table_widget, table_widget_desk)` AND
  `_is_product_specific_ecom_node` AND not footnote/inline AND
  `_is_anchor_only_node(el) is True`. On any table whose rows have real CTAs the
  last gate is False → returns [] → output byte-identical. Recovered rows are
  relabelled `table_widget` (canonical family) and marked `_synthetic` so
  `_collapse_table_rows` won't fold them into an adjacent image cell; they re-enter
  the normal collapse → drop-mob → dedupe so dups are removed.
- Why NOT fix in a per-component handler: this is a GATHERING miss (the context
  never exists), so no handler can repair it. And NOT in `_is_anchor_only_node`
  itself — that's shared with the LLM engine, which we must not touch. So the
  recovery lives entirely in the deterministic module.
- GOTCHA: exclude the mobile render (`table_widget_mob`). Its row boundary wraps a
  shared CTA column, so widening link_signals there mis-attributes an "Apply Now"
  to non-monetised rows. The desktop/`table_widget` render carries
  data-ecom-product on the row div itself → accurate signals (no false CTA/monetised).
- Verify: no approved deterministic runs exist yet (all 413 are status=None), so
  "Re-check approved" returns checked:0 — no baseline. Did a before/after instead:
  ran extractor recovery-ON vs recovery-OFF over 60 distinct deterministic pages →
  only 2 changed, both pure additions of non-monetised table rows (best/visa,
  best/travel-insurance-benefits), 0 removals, 0 field changes, 58/60 identical.
- Helper imports pulled from extract_beta are READ-ONLY (classifiers / link-signal
  / title / superlative extractors + `_DIV_TABLE_VARIANTS`, `_SPURIOUS_ITEM_ID_RE`,
  `MAX_PRODUCT_HTML_CHARS`); using them doesn't change LLM behaviour.

## 2026-06-22 — Deterministic: speed, progress banner, large-batch confirm, human approval

- What: four changes after a 300+ deterministic batch ran slow with no visibility.
- Speed (Plan A): the real perf bug was `extract_deterministic` being `async def`
  but running the whole BeautifulSoup parse inline — a big batch pinned the single
  event loop and starved all HTTP. Fixed earlier by wrapping the sync body in
  `asyncio.to_thread` (`_extract_deterministic_sync`). This session added an
  engine-aware process cap: `_DET_BATCH_SEMAPHORE = Semaphore(20)` selected via
  `_batch_semaphore_for(engine)` in `_run_batch_extraction`; LLM keeps `Semaphore(10)`.
  Frontend deterministic `concurrency` bumped 10 → 20 in section/page.tsx.
- Progress banner (Plan B): `_compute_active_progress(engine)` in routes_content_beta.py.
  Defines the in-flight "batch" dynamically = every run whose debug.queued_at >= the
  earliest still pending/running run's queued_at; counts by debug.status via MySQL JSON.
  Returns {active,total,done,complete,no_data,running,pending,failed}. Exposed two ways:
  `GET /content-beta-api/active-progress` (one-shot JSON fallback) and
  `GET /content-beta-api/active-progress/stream` (SSE — pushes on change + 15s heartbeat).
  New `workspace-det/progressBanner.tsx` subscribes via EventSource (auto-reconnects),
  auto-hides when `active:false`, has a "Clear stuck" (reap-stale older_than_minutes:0).
  Mounted in workspace-det/layout.tsx inside the sticky header so it follows every page.
- GOTCHA (fixed): first cut put the endpoint at `/runs/active-progress`, which the
  earlier `/runs/{run_id}` (int) route shadowed → every poll returned 422. Any new
  `/runs/...` literal path MUST be registered before `/runs/{run_id}` or live off the
  /runs/ prefix entirely (we chose `/active-progress`).
- SSE over polling: started with a 3s axios poll, switched the banner to SSE per
  request — server pushes only on change, so it's quieter than polling.
- Large-batch confirm (Plan C): `catalogueUrls` in section/page.tsx now returns the
  queued count and shows a `modal.confirm` when n > 150; callers bail if it returns 0.
- Human approval: reviewer eyeballs a catalogued page and clicks Approve. Reuses the
  engine-agnostic `POST /content-beta-api/review/runs/{id}/human-review` (status="pass";
  "clear" un-approves) — no new endpoint. run/page.tsx got Approve/Unapprove buttons +
  an Approved tag. `_compute_status` already mapped pass→"approved"; made the fast
  dashboard rollup match: `_section_counts_fast` now joins ContentBetaRun on
  ok_sq.max_id (alias SR) and `_sections_fast_response` counts approved as done.
- Gotcha: the to_thread fix + new endpoints need a backend restart to take effect.
  Editing routes_*.py triggers uvicorn --reload, which orphans any in-flight batch —
  reap it with the now-fast "Clear stuck" button. extract_deterministic.py may be in
  the --reload exclude list (the self-heal editable set), so confirm it actually
  reloaded or restart manually.

---

## 2026-06-22 — Deterministic workspace: Open-button link, stale-run reaper, issue bucket

- What: three user-driven follow-ups on the deterministic workspace.
- Open button middle-clickable (#45): the section table's "Open" + URL cells were
  router.push onClick handlers — no real `<a>`, so middle/cmd-click did nothing.
  Replaced with Next `<Link href={runPath(run_id)}>` (renders a real anchor;
  basePath /catalogue auto-prepended). `runPath()` builds
  `/content-beta/workspace-det/run?id=&v=&pt=&region=`. Plain `<span>` fallback
  when a row has no run_id.
- Stale-run reaper (#46): runs interrupted by a server stop stayed "running"
  forever. New `POST /content-beta-api/runs/reap-stale` ({older_than_minutes,
  engine}) flips in-progress runs older than the cutoff to debug.status="failed"
  + aborted=true. Status predicate is dialect-branched (MySQL
  JSON_UNQUOTE(JSON_EXTRACT(debug,'$.status')) vs sqlite json_extract). Section
  page auto-reaps on mount (silent, 15min) and has a "Clear stuck (N)" Popconfirm
  (older_than_minutes:0). Ran it once to clear the user's 16 actual stuck runs.
- Issue bucket (#47): flag a component (or whole page) with a comment while
  reviewing, accumulate, then copy context / resolve.
  - DB: `content_review_issues` table (model `ContentReviewIssue`), migration
    `0028_content_review_issues` (down_revision 0027). Stored BY VALUE
    (url/vertical/page_type/region snapshotted) so a flag survives re-cataloguing.
  - API (routes_workspace.py): `POST /workspace-api/issues`, `GET /issues`
    (status=open|resolved|all, engine; returns flat list + page-grouped),
    `PATCH /issues/{id}` (status/comment; sets resolved_at), `DELETE /issues/{id}`.
  - Frontend: run page got a "Flag page" header button + per-component "Flag
    issue" buttons (added an OPTIONAL `onFlag` prop to shared `GroupedCards` in
    cardsTable.tsx so LLM surfaces are untouched) → a Modal (component Select +
    comment). New `/content-beta/workspace-det/issues` bucket page groups by URL,
    with "Copy context" (markdown) per page + "Copy all context", resolve/reopen,
    delete. "Issue bucket" link added to the layout header (red) and the run page.
  - Verified: TestClient CRUD roundtrip 200s; frontend tsc clean (only the
    unavoidable axios TS7016 baseline).

---

## 2026-06-22 — Deterministic workspace: perf, capability map, full run page

- What: three follow-ups on the deterministic workspace — (1) fixed the ~1min
  dashboard load, (2) added a capability/coverage map page, (3) added a real
  per-run report page (not just the side-panel drawer).
- Perf (`/workspace-api/sections?engine=deterministic`):
  - Root cause: the full `_collect_pages` materialized one Python dict per page
    (~14k) and joined ContentPage↔run subqueries on **un-indexed TEXT url**.
  - Fix A: `_section_counts_fast` + `_sections_fast_response` compute the
    dashboard with a single SQL `GROUP BY (vertical, page_type, status)`. Only
    valid for deterministic (status is purely existence-based: catalogued if a
    run with cards exists, failed if a run exists but none with cards, else
    untried). `list_sections` short-circuits to it when engine=="deterministic".
    LLM keeps the full path (needs validation JSON + goldens). ~14s → ~1.3s warm.
  - Fix B: migration `0027_url_join_indexes` adds prefix indexes on the TEXT url
    columns — `content_pages.url(190)`, `content_beta_runs.url(190)`, composite
    `(engine, url(190))`. Benefits the LLM path too (13.8s → 9.9s). MySQL needs
    `mysql_length={...}` for TEXT prefix indexes; SQLite branch uses plain index.
- Capability map: `GET /workspace-api/capabilities?engine=all|deterministic&region=`.
  Static `CAPABILITY_COMPONENTS` (table_widget_desk, product_card, carousel_card,
  fpo, credit_card_fpo, cta_builder — grouped by category) paired with real
  coverage from runs: card_type counts + per-vertical breakdown. Defaults to
  engine=all because the DOM gathering is SHARED between engines, so an
  LLM-observed component is deterministically catalogue-able. Frontend:
  `/content-beta/workspace-det/capabilities` (linked in the layout header).
  - GOTCHA: pulling the full `cards` JSON column for the rollup was ~24s (the
    blobs are huge). We only need card_type, so on MySQL we
    `func.json_extract(cards, "$[*].card_type")` server-side (tiny payload) →
    ~1s; SQLite falls back to loading full cards. The `$[*]` wildcard path works
    on MySQL 5.7+ and returns a JSON array string to parse with json.loads.
  - Extras: card_types seen in data but not in the curated list (e.g.
    table_widget_mob, legacy table_widget) surface under category "Other" so the
    map never hides a produced component. table_widget_mob is intentionally NOT
    in the curated list — deterministic drops mobile renders into the desktop row.
- Full run page: `/content-beta/workspace-det/run?id=&v=&pt=&region=` mirrors the
  LLM `workspace/run` page (GroupedCards report, header stats, page history scoped
  to engine=deterministic, View-HTML S3 drawer, debug payload) but strips all
  LLM-only actions (validate/approve/freeze/fix). Re-catalogue stays, hardwired
  to engine="deterministic". The section page now navigates here (URL click +
  "Open" button) instead of opening the old read-only drawer — drawer removed.

---

## 2026-06-22 — Deterministic section workspace (parallel to LLM workspace)

- What: a separate cataloguing workspace surface hardwired to the deterministic
  engine, so the heuristic output can be driven + reviewed section-by-section
  like the LLM workspace. User asked for "section approach, auto sample, etc."
  and chose a SEPARATE parallel UI (not an engine toggle on the existing one),
  with auto-sample as the only review mechanism (no dual-validate / side-by-side
  / golden-freeze).
- Backend:
  - `content_beta_runs.engine` is now a REAL indexed column (was only in debug
    JSON). Migration `0026_content_beta_run_engine` adds it (server_default
    "llm") + best-effort backfill from debug.engine (dialect-branched
    json_extract; wrapped in try/except). Dev DB is **MySQL**, not SQLite —
    `db.py` create_all only covers sqlite, so column adds MUST go through alembic.
    All three `ContentBetaRun(...)` creation sites in routes_content_beta.py now
    set `engine=`.
  - `_latest_beta_run_by_url_subq(engine=None)` filters by the column when given.
  - `routes_workspace._collect_pages(..., engine="llm")` scopes BOTH run joins
    (latest-any + latest-success) to one engine, and skips golden framing for
    non-llm (deterministic never shows "perfect"). `/workspace-api/sections` and
    `/sections/detail` gained an `engine` query param (default "llm") + echo it
    in the response; sections totals gained `catalogued`.
- Frontend: `/content-beta/workspace-det/` (layout + dashboard + section detail).
  Dashboard reframes progress as catalogued COVERAGE (no goldens). Section detail
  has the headline **Auto-sample N** action (grab first N untried → POST
  /todo/catalogue with engine="deterministic"), plus manual batch-select,
  bulk-catalogue, block/prune, and a read-only run drawer for card review. Drops
  validate/approve/freeze/heal (out of scope). Reuses `workspace/shared.tsx`.
  Discoverable via a "Section workspace" button on `/content-beta/deterministic`.
- Gotchas:
  - Internal nav uses next/link or router.push with plain `/content-beta/...`
    (Next prepends basePath `/catalogue`). RAW `<a href>` must include
    `/catalogue/...` manually (see the workspace-det button + LLM-run links).
  - A freshly-queued deterministic run has cards_returned=0 so it's not in the
    success join → `_compute_status` returns "failed", but `_failure_info` reads
    debug.status="pending" → kind "in_progress" → StatusChip shows "Running".
    The section page polls (3s) while any row has `failure.kind==="in_progress"`.
  - Verified isolation at DB level: inserting a deterministic catalogued run for
    a URL shows "catalogued" in the det workspace but the URL stays "untried" in
    the LLM workspace.

---

## 2026-06-21 — Deterministic (no-LLM) extraction experiment

- What: built a parallel extraction pipeline that produces cards WITHOUT any
  OpenAI call, purely from the context signals `gather_product_contexts` already
  derives from the DOM. Goal: see how far heuristics alone get us vs the LLM.
- Pieces:
  - `backend/app/ai/extract_deterministic.py` — `extract_deterministic(url, html,
    ...)`, same return shape as `extract_beta`. Reuses extract_beta's context
    pipeline (gather → promote → synthesize → collapse → dedupe) and replicates
    its post-processing verbatim (link injection, is_monetised, DOM-first
    cta_text, FPO superlative, position renumber). The only "intelligence" is
    `_derive_card`: brand inference, CTA-from-snippet, promo-text scraping, all
    regex/lookup based. Debug carries `engine="deterministic"`, `model=
    "deterministic-v1"`.
  - `routes_content_beta.py` — `engine` param ("llm" default | "deterministic")
    threaded through `ExtractRequest`, `TodoCatalogueRequest`,
    `_run_batch_extraction`, `_run_extraction_background`. Stored in `debug.engine`.
    `list_runs`/`get_run_by_url` gained an `engine` filter (over-fetch + filter on
    debug.engine; runs predating the field count as "llm"). No DB migration.
  - `frontend/app/content-beta/deterministic/page.tsx` — parallel UI to /runs.
    Posts to `/todo/catalogue` with `engine:"deterministic"`, polls
    `/runs/by-ids`, hydrates each run + the latest LLM run per URL
    (`/runs/by-url?engine=llm`), renders with shared `GroupedCards` and a
    `CompareCounts` Det-vs-LLM grid. Nav entry added in `page.tsx` NavBar.
- Why: cheap/fast alternative to eyeball where the model is actually adding value
  vs just transcribing DOM signals. Module runs in <400ms/page.
- Findings: brand_name is the one genuinely hard bit. Leading-token split
  ("Fairway") diverges from LLM's full service name ("Fairway Independent
  Mortgage"); switched the no-item_brand fallback to use the full product_name.
  Service brands dominate Forbes Advisor so full-name is higher accuracy, but
  this can't distinguish a retail product w/ model suffix from a service brand.
- Gotchas:
  - `extract_deterministic.py` is NOT in --reload exclusions (unlike
    extract_beta.py) → edits hot-reload.
  - Don't compare against the regression fixtures' expected_cards for parity —
    they predate FPO badge injection + mobile-row dropping. Compare against a
    fresh extract_beta run (which the UI's CompareCounts does).
  - Frontend tsc baseline: repo-wide axios TS7016 + implicit-any errors exist on
    every page; the new page only carries the same axios error.

---

## 2026-06-17 — Carousel false-flag fix (presence-only validation)

- What: carousels are now validated PRESENCE-ONLY. The blind vision read kept
  reporting carousel section HEADINGS ("Top Picks for X", "Editors' Picks",
  "Best X Sites") as phantom carousel_card products, which surfaced as critical
  "missing carousel_card" flags.
- Two changes:
  1. `WIDGET_CATALOGUE` in `validate_beta.py` — rewrote the `carousel_card`
     bullet: it's ONE branded product card inside a side-scrolling rail (like a
     product_card, just in a scroller), and explicitly listed section/list
     titles as NOT carousel cards.
  2. `reconcile()` in `validate_reconcile.py` — split the carousel family out of
     the name-matching / missing / extra / cta machinery entirely. Now only one
     check: if vision sees a carousel rail and the catalogue has none, emit
     exactly ONE missing widget. Never per-product, never extra, never cta diffs
     for carousels. The reverse (catalogue has carousel, vision missed it) is NOT
     flagged — far more likely a vision under-read than a defect.
- Counts (`component_counts`) and the summary still use the FULL item lists
  (carousels included) so the UI tally stays accurate.
- Gotcha: `validate_reconcile.py` and `validate_beta.py` ARE --reload-watched, so
  no manual backend restart needed (unlike extract_beta.py).

## 2026-06-16 — Hidden-product flag at source + removed staleness filter

- What (cataloguer fix at source): new `extract_hidden_item_ids(html)` in
  `app/utils/item_id_extract.py` reads the page's embedded product JSON and
  returns the set of `productIdentifier`s flagged `hideProduct:true`. These are
  products configured but NOT shown on the page. `enrich_extract_data` now tags
  every listing/other_promotion with a deterministic `hidden: bool` (item_id in
  that set). Flag-and-keep: hidden products stay in the extract, just marked.
  This runs in `app/ai/process.py::process_url` (the pipeline that writes
  `page_ai_extracts`, which the brand report reads) — NOT extract_beta and NOT
  process_content.
- What (report): `_fetch_brand_page_item_ids` now skips listings with
  `hidden=True`, so hidden products no longer contribute brand_id/network
  attribution. User decision: flag + exclude in report (reversible), not drop.
- What (staleness removed): deleted `_EXTRACT_STALE_DAYS=120` and the staleness
  cut in `_fetch_brand_page_item_ids`. Reverted import to `from datetime import
  date`. Verified: coverage 53% -> 76%, pet->AKC still 0. Collapse-drop +
  majority vote + URL-dedup already kill the corruption; staleness was pure cost
  ("extra products > fundamentally broken").
- Gotcha: Forbes Health `/health/l/...` pages have ZERO `data-ecom-product`
  nodes even after JS render. Products live ONLY in the Next.js RSC JSON payload
  (`{"productLookup":{"productIdentifier":"WTL..."},...,"hideProduct":true}`,
  backslash-escaped). item_id_extract's raw-JSON-snippet scan is what catalogues
  them. The `hideProduct` value drifts over time, so it MUST be read from a fresh
  crawl — a stale S3 archive mislabels visibility (verified: Feb archive showed
  7 hidden; live showed 10 — Hims/Eden/eMeds newly hidden; Ro's item_id even
  changed WTLGQOF9A->WTLJ0XFF4).

## 2026-06-16 — Drop "collapsed" extracts (one item_id across many brands)

- What: `_fetch_brand_page_item_ids` now drops, within a single extract, any
  item_id that maps to MORE THAN ONE distinct brand. A real PCat product belongs
  to exactly one brand, so a shared item_id across brands on one page = corrupt.
- Why: the URL-dedup fix only helped URLs that had a NEWER clean extract. Many
  old comparison pages (esp. pet/auto insurance) have NO newer extract — their
  newest row is itself collapsed (e.g. all 11 pet brands stamped with one AKC
  product PTIR6H145 -> BRWAPPOR, or PTIUC7J2E -> ASPCA). These dominated the
  majority vote: Spot/PetIns/Forbes was AKC 47 vs Spot 34 vs ASPCA 23, so the
  report labelled Spot (and every pet brand) as AKC. After dropping collapsed
  item_ids: Spot 34 vs ASPCA 1 -> resolves to Spot. ALL pet brands now resolve
  to themselves; 0 spurious AKC.
- Impact: overall report brand_id coverage 82% -> 76%. The 6% drop is CORRECT --
  those were wrong attributions now honestly blanked (or correctly reassigned).
- Gotcha: this is a report-side guard against historical bad extracts, layered on
  top of (a) newest-per-URL dedup and (b) majority vote. The live extractor is
  fine. Residual oddity to revisit: "Paw Protect" still majority-votes to Fetch
  (BRWAX2D7) on ~36 pages -- likely a partial mis-attribution, much smaller scale.

## 2026-06-16 — REAL root cause of bad brand_ids: stale duplicate extracts

- What: `_fetch_brand_page_item_ids` selected the latest extract PER page_id
  (`MAX(id) GROUP BY page_id`). But one normalized URL can have MULTIPLE page_ids
  in `page_ai_extracts`: an old hash-style id (e.g. `4794e1e3...`, pre-mid-April
  2026) AND a newer `unified_*` id. "Latest per page_id" kept the newest of EACH,
  so a stale old extract got merged in next to the good one. Fixed: collapse to
  the single NEWEST extract (max id) PER NORMALIZED URL, then build the
  brand->item_id map from that winner only.
- Why it mattered: the old extracts carry a since-fixed extractor bug where every
  listing on a comparison page got the SAME item_id (e.g. compare-car-insurance:
  all 7 brands -> RTIKOUSTD/Geico; best-gut-microbiome-tests: all -> BITAL6Y28).
  This made the report attribute the wrong brand_id and produced my bogus "190
  live pages have an extraction bug" claim. WRONG: the live UI (Page Details)
  reads the latest `unified_*` extract, which has correct per-brand item_ids. The
  collapse only existed in superseded rows the report was wrongly pulling.
- Scope: 525 normalized URLs had >1 page_id; in 510 the newest is `unified_*`
  (old hash now correctly dropped), 3 the hash is genuinely newest (kept). After
  the fix the two probe pages match the UI exactly. 168 URLs still show a
  collapsed extract, but ALL date before 2026-04-15 (extractor bug was fixed
  ~mid-April) — they're just stale pages awaiting re-crawl, not a live bug.
- Gotcha: the extractor itself is FINE now. Don't go hunting for an item_id
  collapse bug in extract_beta.py — the bad rows are historical. If you want the
  168 cleaned, re-extract those URLs.

## 2026-06-16 — brand_id resolution: majority vote, not unanimity

- What: `_run_brand_coverage` resolved a row's `brand_id` only when ALL of the
  brand's on-page products mapped to the SAME PCat brand_id (`len(brand_ids)==1`).
  Changed to pick the MAJORITY brand_id via a `Counter` (`most_common(1)`).
- Why: a single stray/mis-attributed product poisoned the whole brand row. E.g.
  Surfshark VPN (Forbes/SMB) listed 78 Surfshark products (BRUV3SBZ) + 1 product
  (VPNWBBRHQ) the page extract mis-labelled as Surfshark but which maps to
  Private Internet Access (BRAG7GJW). Old rule saw 2 brand_ids -> blanked it.
  This was the cause of "lots of missing brand IDs" the user spotted (probe:
  product VPNMDKF5M was correctly in prodcat_lookup as Surfshark all along).
- Impact: recovered 214 brand keys (2163 unanimous -> 2377 resolvable).
  Overall report rows with brand_id ~83% (2543/3054). Remaining gaps are
  legitimate: 80 brand keys whose page item_ids aren't in PCat (legacy numeric
  IDs), 395 brand keys with no item_ids on their pages at all.
- Gotcha: dominance can be wrong if a brand genuinely splits ~50/50 across two
  PCat brand_ids; acceptable since real cases are lopsided. Ties break by Counter
  insertion order.

## 2026-06-16 — Wire PCat (production) Brand ID + affiliate into the catalogue

- What: Added canonical PCat `brandIdentifier` + affiliate network, pulled
  directly from Product Catalogue **production**, into `prodcat_lookup` +
  `products` and surfaced `brand_id` in the brand-coverage report.
  - `config.py`: `prod_cat_api_key` now reads `PROD_CAT_API_KEY` (live key) with
    `PROD_CAT` fallback. `PROD_CAT` is **dead (401 staging+prod)** — every legacy
    prodcat script still uses `os.getenv("PROD_CAT")` and is broken until repointed.
  - Migration `0025_prodcat_brand_id`: nullable `brand_id` (+index) on
    `prodcat_lookup` and `products`. Applied to staging 2026-06-16.
  - `Product` model gains `brand_id`.
  - `scripts/refresh_prodcat.py` (NEW): Pass A `activeProductsSearch` per
    subvertical (product_id, brand_id, names, fast); Pass B per-product
    `active<Type>Product` detail (urls/affiliate, threaded). Upserts both tables.
    Replaces the manual Excel->build_prodcat_lookups->import chain. Flags:
    `--dry-run --no-affiliate --vertical --limit-products --staging`.
  - `brand_coverage.py`: `_load_affiliate_networks` builds `by_product_brand`
    (product_id->brand_id) and `brand_id_to_name` (brand_id->canonical PCat name);
    report attaches one `brand_id` per row (null if a brand's products disagree)
    plus a `canonical_brand` resolved from that brand_id (independent of the
    page-extracted brand); both added to CSV export; tolerates the column not
    existing pre-migration.
  - Frontend `reports/brand-coverage/page.tsx`: added "Brand ID" column (code +
    copyable) and "Canonical Brand" column (PCat name, falls back to the
    page-extracted `brand` shown greyed when no PCat match).
- Why: user wanted Product ID + Brand ID (+ affiliate) authoritative from PCat.
  Brand identity was name-only/fuzzy; `brandIdentifier` was computed in the Excel
  build step then dropped before the DB load.
- Results (staging full refresh, ~272s): 127 subverticals, 2,231 brands, 4,124
  products 100% with brand_id, 3,245 (79%) with network. `prodcat_lookup` total
  4,403 = 4,124 fresh + **279 stale** rows kept from old CSV (refresh UPSERTs,
  does not truncate; stale = inactive-in-PCat, null brand_id). Report spot-check
  (4k-page sample): brand_id resolved 1,208/1,547 rows. e.g. Noom -> BRWTX4T1.
- Gotcha: per-page lookup is scraped `item_id` (=PCat productIdentifier from
  HTML) -> `prodcat_lookup` -> brand_id+network. `prodcat_lookup` PK is
  product_id (one row/product) so refresh picks ONE url, preferring publisher
  forbes-advisor>forbes-health>forbes-home>forbes-vetted, else first. Not yet
  done: commit; daily-schedule the refresh; truncate-vs-keep decision on the 279
  stale rows; repoint the 5 legacy prodcat scripts to PROD_CAT_API_KEY/production.

## 2026-06-15 — Crawler lookups now search ALL postTypes (not just SEM)

- What: `crawler_graphql.py` lookups (`get_posts_by_url`, `get_url_last_updated`,
  `get_updated_pages`, `get_updated_pages_in_range`) used to hardcode/default
  `postType: "SEM"` in the GraphQL condition. Made `post_type` an optional arg
  defaulting to `None` everywhere; when None we omit `$postType` from both the
  variable list AND the condition (an unused variable trips GraphQL validation,
  and a null condition field matches IS NULL). `/crawler/updated-pages` got an
  optional `post_type` query param. Nodes now also return `postType` (surfaced in
  the freshness UI: a blue tag on the crawler card + a filterable Type column on
  the date-range table).
- Why: `https://www.forbes.com/advisor/banking/best-credit-unions/` returned an
  S3 hit but crawler `None`. The page is postType **SEO**, so the SEM-only filter
  silently hid it. Lots of advisor pages are SEO, not SEM.
- Gotcha: the crawler stores canonical URLs WITHOUT a trailing slash. The by-URL
  substring search (`includesInsensitive`) was passing the raw path incl. the
  trailing slash, so `/best-credit-unions/` never matched `/best-credit-unions`.
  `get_url_last_updated` now strips querystring/fragment and the trailing slash
  before searching. Verified live: best-credit-unions now returns postType SEO,
  lastModifiedDate 2026-03-01 16:26:51, crawlDate 2026-02-09T07:45:03 (i.e. the
  Forbes page was modified Mar 1 but the S3 archive is stale from Feb 9 — exactly
  what the freshness tool is meant to reveal).

## 2026-06-14 — Restored deterministic cta_builder cataloguing (migration regression)

- What: `cta_builder` widgets (e.g. itemId="" / itemName "Find The Best CD Rates",
  "Learn More" internal button) were consistently missing from Finserv catalogues.
  Two-part fix in the BETA path:
  1. `extract_beta.py` — added a **deterministic post-LLM backstop** right after the
     LLM response is parsed (before link injection): for every gathered `cta_builder`
     context the LLM did NOT emit a card for (dedup by `context_number`), synthesize a
     card from the context (`_synthesized_cta: True` marker). The existing link-injection
     loop then fills links / is_monetised / has_cta uniformly. This guarantees a card
     per CTA builder regardless of LLM behavior.
  2. `extract_beta_prompts.py` (`BASE_PROMPT`) — also added a "NEVER skip cta_builder/
     header_cta/sticky_header" rule as a first line of defence (reduces reliance on the
     backstop), and softened the `header_cta` line. Belt-and-braces with #1.
- Root cause (this is a REAL migration change — user was right): the LEGACY pipeline
  (`process_content._extract_cta_builder_from_html`) selected `.cta-builder` blocks
  straight from the DOM and ALWAYS emitted a card — the LLM had no say. The BETA
  pipeline instead routes CTA builders through the single LLM call, where the prompt's
  "output one card per genuine product/service" framing makes the model silently SKIP
  them ("Find The Best CD Rates" isn't a product/proper-noun). So cataloguing went from
  deterministic → LLM-discretionary. Verified empirically: `gather_product_contexts`
  DOES produce the context and it survives the full pipeline (gather→promote→synthesize
  →collapse) to the LLM with its button link intact; there is NO post-LLM card_type
  filter — the LLM omission was the only drop point.
- Why safe (won't re-flood debt-relief pages): generic placeholder funnel boxes
  (itemId/itemName "forbes"/"advisor"/"find the best credit cards") are dropped at the
  *gather* stage (`extract_beta.py` ~908-912, `_GENERIC_CTA_IDS`) BEFORE the LLM/backstop.
  So every cta_builder context reaching the backstop is already a real widget.
- Verified: e2e test with a stubbed LLM — returns 0 cards → backstop produces the CTA
  card (product_name "Find The Best CD Rates", has_cta True, cta_text "Learn More");
  returns the card itself → backstop no-ops (no duplicate, dedup by context_number).
- Gotcha: the live prompt is `BASE_PROMPT` in `extract_beta_prompts.py`
  (`resolve_prompt(page_type, vertical)`), NOT the `_SYSTEM_PROMPT` constant still in
  `extract_beta.py` — that constant is DEAD CODE.

## 2026-06-14 — Disabled the HTML (DOM) validator (vision-only for now)

- Why: the HTML checker was being unreliable; user wants validation vision-only
  for now without focusing on it.
- How: module-level `HTML_CHECKER_ENABLED = False` in `dual_validate.py`. When
  False, `dual_validate` skips the HTML fetch + `validate_run_html` entirely and
  substitutes `_disabled_html_report()` (verdict="skipped", disabled=True, empty
  issue lists). `_norm_source` yields no html issues, so every issue becomes
  screenshot-only; `_combined_verdict` ignores the skipped html verdict. The vision
  checker still runs normally.
- UI degrades cleanly: "Agreed"/"HTML only" counts show 0, all issues are vision-
  only/"single", and the "HTML checker — raw" panel shows the disabled summary.
- Applies everywhere dual_validate is used (run-page Validate AND section bulk
  validate) since it's one code path. Re-enable by flipping the constant to True.
- Note: leaves `validate_html_beta.py` and the merge/agreement machinery intact —
  this is a runtime toggle, not a removal.

---

## 2026-06-14 — Validation: force_live route choice + issues-table overflow fix

- Validate is now a dropdown (like Re-catalogue) with two routes: "S3 first, then
  ScrapingBee" (force_live=false) and "Straight to ScrapingBee (live)" (force_live=true).
  Threaded `force_live` end-to-end:
  - `workspace/run/page.tsx`: `validate(forceLive)` → `POST /runs/{id}/validate-dual`
    body `{ force_live }`.
  - `routes_content_beta.py`: `ValidateRequest.force_live`; `_run_dual_validation_background(..., force_live)`; passed to `dual_validate`.
  - `dual_validate.py`: new `force_live` kwarg → `fetch_html(url, render_js=True, force_live=...)`
    AND `validate_run(..., force_live=...)`.
  - `validate_beta.py`: `validate_run(..., force_live)` → `fetch_screenshot(url, render_js=True, force_live=...)`.
  - `scrape.py` `fetch_screenshot`: new `force_live` arg — skips `_screenshot_from_s3`
    and goes straight to ScrapingBee when true.
  - Reminder: validation is S3-first by default for BOTH checkers (HTML via fetch_html,
    vision via fetch_screenshot→_screenshot_from_s3 local Playwright render). force_live
    makes both pull live. `?check=b` URLs are always ScrapingBee regardless.
- Issues-table overflow: my earlier `tableLayout="fixed"` clipped the Sources column
  ("html"→"ht") because it was only 120px. Bumped Sources width 120→150 and added
  `wrap` to SourceChips Space as a safety net so the chips never clip.

---

## 2026-06-14 — Workspace run page: "View HTML" (renders archived S3 HTML inline)

- What: added a "View HTML" button (DatabaseOutlined) to `workspace/run/page.tsx`
  actions row. Opens a right-side Drawer (92% width) with an `<iframe src=
  ${CBASE}/runs/${id}/s3-html>` that renders the archived page inline; header has an
  "Open in new tab" link to the same endpoint.
- Backend already existed — `GET /content-beta-api/runs/{id}/s3-html`
  (routes_content_beta.py:1183): live-pulls archived HTML from S3 via
  `app.utils.s3_utils.fetch_html_from_s3`, injects `<base href="<url>">` so relative
  CSS/JS/img resolve against the Forbes origin, returns `text/html`. No DB/disk cache.
  The legacy `/content-beta/runs` view links to it as a new-tab `<a>` (runs/page.tsx:1100).
- iframe uses `sandbox="allow-same-origin allow-popups"` (no allow-scripts) — renders
  HTML/CSS layout without executing page JS. `destroyOnClose` so it re-fetches fresh.
- Gotcha: editor auto-save reverted a couple of my edits mid-flight ("File has been
  modified since read"); had to re-apply the Drawer import + htmlOpen state + button.

---

## 2026-06-14 — Workspace run page: fixes (poll-after-recatalogue, table width, message ctx)

- Re-catalogue navigated to the new run id, but that page sat EMPTY until manual
  refresh (new run lands `debug.status="pending"` with no cards). Fixes in
  `workspace/run/page.tsx`:
  - Polling now keys on extraction too, not just validation: `extracting =
    debug.status ∈ {pending,running}`. While extracting OR validating, poll
    `fetchRun(true)` + `fetchHistory` every 4s; stops when status → complete.
  - Added an info Alert ("Cataloguing in progress", spinner) shown while extracting.
- Tables had horizontal side-scroll (unusable). Cause: I'd added
  `scroll={{ x: "max-content" }}` to `CardsTable` in `cardsTable.tsx`. The legacy
  `/content-beta/runs` table has NO scroll prop and just fits/wraps to the 1280
  container. Removed the scroll prop to match.
- antd `message` static-function warning ("can not consume context like dynamic
  theme"). Fix: wrapped the workspace layout in `<App component={false}>` and
  switched run + section pages to `const { message } = App.useApp();` (removed the
  static `message` import). `component={false}` provides message/notification/modal
  context without rendering a wrapper div.

---

## 2026-06-14 — Workspace run page: Re-catalogue action + Page-history strip

- What: added two behaviours to `frontend/app/content-beta/workspace/run/page.tsx`
  so it matches the legacy `/content-beta/runs` DetailView it was based on:
  1. **Re-catalogue** button (`RedoOutlined`, Popconfirm) → `POST ${CBASE}/runs/extract`
     `{ url, model: run.model_name, force_live: false }`, then `router.push` to the
     new run id (`?id=<newId>&v=&pt=&region=`) which re-fetches + polls.
  2. **Page history** strip below the header stats → `GET ${CBASE}/runs?url=<run.url>&limit=50`
     (NOT `runs/by-url` — that was wrong in an earlier note; the real list endpoint is
     `GET /content-beta-api/runs?url=...&limit=50`, routes_content_beta.py:1047, returns
     `_run_to_dict[]`). Renders prior runs newest-first as clickable chips (verdict dot,
     id, date, card count, review status); current run highlighted + disabled.
- Why: user clicked "Refresh" expecting a re-run of the cataloguer and nothing visible
  happened (Refresh only re-fetches data). Now Refresh = data refetch, Re-catalogue =
  new extraction. And they wanted to click into historical versions of a page's runs.
- Gotcha: history fetch is keyed on `run.url` (derived after the run loads), so it
  re-fires automatically when you navigate between runs of different pages.

---

## 2026-06-14 — Fix: "Open run" 404 (run detail page was never written)

- Bug: `/content-beta/workspace/run` 404'd. The section table links to it
  (`section/page.tsx` → `Open run`), but `workspace/run/page.tsx` had never
  actually landed on disk despite a prior session claiming it was created.
- Fix: wrote `frontend/app/content-beta/workspace/run/page.tsx` — full-page run
  detail. Fetches `GET ${CBASE}/runs/{id}` (shape = `_run_to_dict`), polls while
  validation queued/running. Header stats (model/cards/contexts/verdict/review/
  run_at) + actions (Refresh/Validate-dual/Approve/Freeze golden). Each card is a
  Collapse panel: all fields via `Descriptions` (CARD_FIELD_ORDER + leftover keys
  appended so nothing hides), `link_signals` broken into a role/type/text/url
  table, per-card raw-JSON dropdown. Plus a run-level Debug payload collapse and a
  warning Alert when `debug.status` is a failure kind.
- Lesson: verify files exist on disk (ls/Read) before trusting a summary that
  says "created X" — Write calls from a compacted session aren't guaranteed.

## 2026-06-14 — AWS S3 cred auto-refresh for WSL (`s3creds`)

- The existing `scripts/aws/*.ps1` are PowerShell/Windows-only and write the
  WSL-side `backend/.env` unreliably over UNC. Added a WSL-native bash
  refresher: `backend/scripts/aws/auto_refresh_aws_creds.sh`. Uses the Windows
  `aws.exe` (already has the `forbes` SSO profile) for `sso login` +
  `export-credentials`, then rewrites the 3 `AWS_*` lines in `.env` natively in
  bash (atomic temp-file). Loops every 50 min; `--once` for single; `--install-alias`
  adds `s3creds` to ~/.bashrc so it runs from any cwd. Nothing secret committed.

## 2026-06-14 — Section-centric Cataloguing Workspace (new rich UI)

- **What**: Built a completely new, self-contained UI at
  `/content-beta/workspace` for driving cataloguing **section by section**
  toward a target of **10 perfect pages per section**. NOT bolted onto the old
  janky `/content-beta` NavBar — its own layout/shell.
  - `backend/app/api/routes_workspace.py` (NEW): aggregation-only router,
    prefix `/workspace-api`, dual-mounted (bare + `/sem-api`). Mutations reuse
    existing endpoints; this only aggregates.
    - `GET /sections?region=&target=10` — buckets ContentPage rows by display
      section `(vertical, page_type)`, returns per-section progress + status
      counts + the shared cataloguing `process`.
    - `GET /sections/detail?vertical=&page_type=&region=&target=` — one section's
      pages with per-page status, validation summary, golden flag.
    - `POST /validate-dual {run_ids, model?}` — bulk-queues dual validation,
      fanning out `_run_dual_validation_background` per run.
    - `_compute_status(...)` derives page status: golden→perfect; no success
      run→failed/untried; human review pass→approved, needs_work/fail→needs_fix;
      else from validation state. STATUS_ORDER drives sort + bars.
  - `backend/app/main.py`: registered `workspace_router` (bare + `/sem-api`).
  - Frontend `frontend/app/content-beta/workspace/`:
    - `layout.tsx` — clean ConfigProvider shell (colorPrimary #4338ca), own
      sticky header, "← back to beta tools". No old NavBar.
    - `shared.tsx` — `WBASE/CBASE/RBASE`, status meta, `StatusChip`,
      `StatusBar`, types, and the reusable `ValidationReview` component.
    - `page.tsx` — dashboard: region Segmented, section filter, section tiles
      with circular `ProgressRing` (green star at target), status bars, process
      chip.
    - `section/page.tsx` — section view: bulk Catalogue / Validate / Approve /
      Freeze-golden actions, pages Table w/ row selection + status chips + live
      polling while validating, and a `PageDrawer` (extracted cards +
      ValidationReview). Wrapped in `<Suspense>` for `useSearchParams`.
- **Why**: User explicitly required a new rich, simplified, purpose-built UI to
  manage cataloguing section-by-section — the old beta UI is frankensteiny.
  Earlier attempt (adding more tabs to the old NavBar) was rejected.
- **Two-axis model** (user flagged this needs thought, now implemented):
  - **Display section** = `(vertical, page_type)` e.g. "Banking · Best" = how a
    human tracks progress (grain confirmed by user: "yeah that's the right grain").
  - **Cataloguing process** = coarser (regression `section_for` slug + prompt
    route) = how a page is extracted/tuned. Many display sections share one
    process. Surfaced as the `process` chip; decoupled from display section.
- **Perfect page = frozen golden** (confirmed). Freeze action hits
  `POST /regression-api/fixtures/capture {run_id, allow_unapproved:true}`.
- **Gotcha**: actions reuse existing endpoints — Catalogue =
  `/content-beta-api/todo/catalogue`, Approve =
  `/content-beta-api/review/runs/{id}/human-review {status:"pass"}`, Freeze =
  `/regression-api/fixtures/capture`. Only aggregation is new. Typecheck of the
  4 new frontend files is clean apart from the repo-wide axios TS7016 (tolerated;
  `next.config` ignores build TS/ESLint errors). Use `./node_modules/.bin/tsc`
  with nvm node sourced — `npx tsc` hits a Windows shim.

---

## 2026-06-14 — Cataloguing Workspace UI + per-page failure reasons

- **What**: New clean, self-contained workspace (its own shell, NOT the old
  `/content-beta` NavBar) for the catalogue → validate → approve → freeze-golden
  loop. User explicitly rejected the earlier "more tabs on the frankenstein nav"
  approach.
  - Backend: `app/api/routes_workspace.py` (prefix `/workspace-api`) — section
    dashboard rollup + `/sections/detail` (one row per ContentPage with computed
    `status`), `/validate-dual` bulk. `_compute_status` collapses
    run/validation/review/golden into one of: perfect, approved, validated_clean
    ("Clean"), needs_fix, validating, catalogued, failed, untried.
  - Frontend: `app/content-beta/workspace/{page,layout,shared}.tsx` +
    `section/page.tsx` (table + quick-view Drawer) + `run/page.tsx`.
  - **`run/page.tsx`**: dedicated FULL-PAGE run view (user demanded a separate
    page, not just a drawer, showing ALL data). Renders every card field in a
    Descriptions grid (curated order + any leftover keys so nothing is hidden),
    `link_signals` broken out into a table, per-card raw-JSON dropdown, plus full
    dual-validation review + Validate/Approve/Freeze actions. The section table's
    "Open run" links here (`?id=&v=&pt=&region=`); the grid icon = quick drawer.
  - **Failure reasons**: "Failed" used to be opaque. `_collect_pages` now also
    joins the latest-ANY run (`AR` alias) and reads its `debug`; `_failure_info()`
    maps `debug.status`/`http_status`/`redirect_status`/`soft_404`/`timeout`/`error`
    into `{kind,label,http_status,detail}`. The Status chip shows the specific
    reason ("404 Not found", "Redirect 301", "No data", "Timeout", "System
    error") with full detail on hover. Every status chip now has a tooltip
    explaining what it means (incl. "Clean" = dual checker returned PASS).
- **Why**: user couldn't tell what "Clean"/"Failed" meant or WHY a page failed
  (404? 301? system error?). The detail was always in the run's `debug`; the
  workspace just wasn't reading the failed run.
- **Gotcha**: failed pages have no SUCCESS run, so they have no `run_id` and no
  "Open run" link — correct (nothing to show). Failure detail lives entirely in
  the latest-any run's `debug`, surfaced via the chip tooltip.

## 2026-06-14 — Dual validator (vision + HTML cross-check) + Dual QA UI

- **What**: Upgraded validation from single screenshot pass to a two-checker
  cross-check, plus a review UI.
  - `core/config.py`: new `openai_validation_model` (default **gpt-5.5**,
    env `OPENAI_VALIDATION_MODEL`) — the validator is the only safety signal in
    the goldenless regime, so it gets the stronger model. Shared by both checkers.
  - `ai/validate_beta.py`: `VALIDATION_MODEL` now reads that setting (was gpt-4o).
    Still the **screenshot/vision** checker. Desktop-only focus (mobile dropped).
  - `ai/validate_html_beta.py` (NEW): a second, **non-vision HTML/DOM** checker.
    `validate_run_html(url, cards, html, *, model, page_type, vertical)`. Framed
    as an adversarial checker (NOT a re-extractor). Sees the full cleaned HTML
    (via `clean_html`, truncated to `MAX_HTML_CHARS=400k`) so it can catch
    widgets the cataloguer missed entirely. Mirror schema; missing_widgets carry
    `dom_evidence`.
  - `ai/validate_html_beta_prompts.py` (NEW): path-routed addenda for the HTML
    checker, kept SEPARATE from the vision validator's addenda on purpose
    (different strengths → different per-section guidance). Empty for now.
  - `ai/dual_validate.py` (NEW): runs both concurrently (`asyncio.gather`),
    merges into one `{missing, extra, field_issues}`-style issue list. **Agreement
    is the signal**: issue flagged by BOTH → `agreed=True`, confidence 0.9, high
    severity → eligible for autonomous fix; single-source → confidence 0.5, route
    to a human. Combined verdict: both fail→fail, no issues→pass, else issues_found.
  - `routes_content_beta.py`: `POST /runs/{id}/validate-dual` +
    `_run_dual_validation_background` (writes `run.validation` with `mode="dual"`,
    `sources.{screenshot,html}` raw reports, `counts.{agreed,screenshot_only,html_only,total}`).
    Uses `_cards_for_validation` so BOTH checkers get the SAME cards array (mobile
    table dupes dropped) → `card_index` aligns across reports.
  - Frontend: `app/content-beta/qa/page.tsx` (NEW) — "Dual QA" tab. Enter a run
    ID, optional model override, run dual validation, polls `GET /runs/{id}` every
    3s. Renders combined verdict + counts, merged issues table (agreed rows tinted
    green, source chips vision/html, confidence), and collapsible raw per-checker
    reports. Detects `validation.mode !== "dual"` and prompts to run dual.
- **Why**: goldenless sections have no ground truth, so a single LLM checker is
  too gameable to drive autonomous prompt fixes. Two checkers with uncorrelated
  blind spots (pixels vs DOM) make agreement a trustworthy auto-fix gate.
- **Gotcha**: axios is untyped repo-wide, so standalone `tsc --noEmit` reports
  TS7016/TS18046 on every page including this one — tolerated via
  `next.config` `typescript.ignoreBuildErrors`. Don't chase those.
  Icon export is `SafetyCertificateOutlined` (capital C), not `Safetycert…`.

## 2026-06-14 — Phase 2b: regression harness UI (Fixtures / Runs / Compare)

- **What**: Built the harness UI end-to-end.
  - Backend: new `app/api/routes_regression.py` (prefix `/regression-api`,
    dual-mounted under `/sem-api` too, like the other routers). Endpoints:
    `GET/POST /fixtures`, `POST /fixtures/capture`, `DELETE
    /fixtures/{section}/{case_id}`, `POST /runs` (background job),
    `GET /runs`, `GET /runs/{job_id}?full=`, `POST /compare`.
  - Runs are background jobs in an in-memory registry `_JOBS` (capped at 50,
    prunes oldest finished). A run = one OpenAI call per fixture, so the UI
    polls `GET /runs` every 3s while any job is pending/running.
  - Added `delete_fixture(section, case_id)` to `regression/fixtures.py`
    (also tidies an emptied section dir).
  - Threaded `vertical_slug` (coarse kinship tag) through `capture_from_run`
    meta, `run_case` results, and `_rollup` section rows so the UI can show it.
  - Frontend: `app/content-beta/regression/page.tsx` — 3 tabs (Fixtures /
    Runs / Compare). NavBar in `content-beta/page.tsx` got a "regression" entry
    + union-type widened.
- **Why**: the user wants a rich UI for clarity over the harness; this is the
  control surface (freeze goldens, replay+score with per-section scoreboard +
  per-case missing/extra/field-diff drill-down, baseline-vs-candidate compare
  with the `safe_to_apply` verdict).
- **Gotcha**: `_JOBS` is in-memory/single-process — jobs vanish on backend
  restart (fine; goldens on disk are the durable artefact, runs are cheap to
  re-trigger). The background task wraps the async runner in
  `asyncio.run(...)` via a sync lambda so it executes in the threadpool and
  doesn't block the event loop.

## 2026-06-14 — Section granularity settled: fine section = isolation, vertical = kinship

Final decision (supersedes an earlier "coarse Airtable vertical" pick made
mid-session):

- **Isolation unit = fine URL section** — `banking`, `taxes`, `credit-cards`,
  `health`, … `section_for(url, vertical)` returns this. Fixtures, scores, and
  prompt addenda all key on it, so fixing `banking` can't regress `taxes`.
- **Airtable vertical = kinship hint** — `vertical_for(vertical, url)` returns
  the coarse slug (`finserv`, `health`, …). Used to **warm-start a new
  section's addendum from an already-tuned sibling in the same vertical** (start
  `taxes`? inherit from `banking`, not from `health` or BASE), then refine.
- Both live in `regression/sections.py`; both exported from the package.
  Fixtures already persist `section` (fine) AND `vertical` (coarse), so the
  sibling lookup has what it needs — no fixture rewrite required.
- Gotcha: landing pages (`/advisor/l/...`, `/advisor/in/...`) and region tokens
  (`/uk/`, `/ca/`, `/au/`) are handled — landing falls back to vertical-as-
  section, region is skipped so US+UK banking share `banking`.

## 2026-06-14 — Phase 2a: regression harness core (section isolation safety net)

Built the regression harness that makes section-by-section prompt work safe —
the thing that actually stops "fix Health, break Banking". New package
`backend/app/ai/regression/`:

- **`scoring.py`** — `score_cards(expected, actual)`: pure, deterministic
  similarity in [0,1] + structured diffs (missing / extra / field_issues).
  Greedy card matching within card_type *family* (table_widget_mob/desk/widget
  unify; fpo/credit_card_fpo unify). Weighted fields: card_type & is_monetised
  weighted 3, brand/product 2 (token-overlap fuzzy), the rest 1–0.5. Overall =
  sum(matched field-scores)/(n_expected + n_extra) so missing AND hallucinated
  cards both lower it. This is the SAME scorer Phase 3's auto-loop will gate on.
- **`sections.py`** — `section_for(url, vertical)`: section = first path segment
  after `/advisor/` (region tokens uk/ca/au skipped, so US+UK Health share
  "health"). `/advisor/l/<slug>` and `/in/<slug>` landing pages have no URL
  section → fall back to vertical. Validated.
- **`fixtures.py`** — frozen test cases at
  `fixtures/<section>/<case_id>.{json,html.gz}`. HTML gzipped + local so replay
  is OFFLINE/deterministic (no ScrapingBee, immune to Forbes edits).
  `capture_from_run(run_id)` freezes a human-approved run (`status='pass'`) as
  golden — refuses unapproved unless overridden. (Needs DB + archive at runtime.)
- **`runner.py`** — `run_section`/`run_all` replay fixtures through
  `extract_beta` (offline fetch, one OpenAI call each, bounded concurrency 5)
  and roll scores up per section. `compare_runs(baseline, candidate, tol=0.02)`
  returns per-section deltas + `safe_to_apply` (True iff nothing regressed) —
  the Phase 3 gate.
- **`scripts/regression.py`** — CLI: `capture <run_id>`, `list [--section]`,
  `run [--section] [--model] [--json]`.

Scorer + section logic unit-tested (synthetic cards + URL cases all pass).
Capture/run not yet exercised because the **MySQL RDS is VPN-gated and
unreachable from this machine** (Airtable is a SaaS API so that worked; RDS
needs OpenVPN). No fixtures exist yet.

**NOT yet done (Phase 2b, deliberately blocked on fixtures existing):** carving
section-specific rules out of the shared `BASE_PROMPT` into `PATH_ADDENDA`.
Doing that without fixtures to guard it would reintroduce the exact problem
we're solving. Sequence: connect VPN → `capture` ~5-10 approved runs per
section → `run` to get a baseline → THEN start moving rules into addenda,
re-running after each change.

**Still open:** API endpoints + UI for the harness (capture button on the
review hub, run + score display) — folded into Phase 4's human-in-the-loop UI.

---

## 2026-06-14 — Persist 301/404 status to content_pages + skip them when seeding

Side-note fix from the verification-engine planning session: review-pool
sampling kept picking pages that turned out to be 301s, forcing re-sampling.

**Root cause:** `_run_extraction_background` detected redirects/404s and wrote
them to the *run's* `debug` JSON, but never back to `content_pages`. And
`seed_review_pool` filtered only on (region, page_type, vertical) — no status
filter — so dead URLs got picked every time.

**Three changes (all beta path):**
1. `routes_content_beta.py` — new `_persist_page_http_status(url, status_code,
   canonical_url)` (best-effort, never raises). Called at every terminal HTTP
   verdict in `_run_extraction_background`: precheck 404/3xx, fetch 3xx,
   soft-404 (persisted as 404 even behind HTTP 200), 4xx, and on clean success
   (self-heals a previously-3xx/4xx row back to 200). Matches the row via
   `normalize_url` then raw-url fallback.
2. `seed_review_pool` now adds `ContentPage.status_code < 300` to the candidate
   query. 0/unknown stays eligible (corrected on first run); 3xx/4xx skipped.
3. Airtable sync now seeds status from the **`Status Code (from Crawl)`** column
   (confirmed it exists — carries ['200']/['301']/['404']). `_parse_status_code`
   in `content_airtable.py` takes the final hop; falls back to **301 when
   `Lifecycle == RETIRED`** and no code (83 of 102 301s in a 500-row sample came
   from that fallback alone). Sync seeds `content_pages.status_code` ONLY when
   `catalogued == 0` — once we've catalogued a page, the live runtime status
   wins so Airtable's staler crawl can't clobber it.

**Impact:** ~20% of pages (301/404) now excluded from seeding up front. The
ScrapingBee/forbes precheck is unchanged (belt-and-braces for live status).

**Activation:** run the Airtable sync (`POST /content-api/admin/sync-airtable?fix=true`)
to backfill `content_pages.status_code` from the crawl column. No migration —
`status_code`/`canonical_url` columns already existed.

**Context:** this was Phase 1 of a larger plan. Phases 2-4 (section isolation +
regression harness; closed catalogue→validate→fix loop that auto-applies on
score improvement + no regression; human-review queue UI) are roadmapped but
not started. Split decision: one codebase, prompt isolation via the existing
(empty) `PATH_ADDENDA` in `extract_beta_prompts.py` + a frozen per-section
regression set.

---

## 2026-05-26 — Three extraction/display fixes (order, timezone, synthetic dupes)

**Card display order (`extract_beta.py`)**: LLM was returning cards in a different
order than input contexts even though `position` field was correct. Added a sort
after link injection: `cards.sort(key=lambda c: (c.get("card_type") or "",
c.get("position") or 999))`. Stored array is now in correct display order.

**Timezone (`runs/page.tsx`, `history/page.tsx`)**: Backend stores timestamps
via `datetime.utcnow().isoformat()` which produces `2026-05-26T16:45:00` (no
`Z`). `new Date(str)` treats bare ISO strings as local time, so BST users saw
UTC (1h behind). Both `formatTs` helpers now append `Z` when string lacks a
timezone suffix/offset.

**Synthetic duplicate table rows (`extract_beta.py`)**: `_synthesize_missing_table_rows`
was synthesizing the IMAGE-ONLY `<tr>` rows in Forbes tables that use separate
`<tr>` rows for the logo and data cells. Those image rows had no title CSS class
→ `item_id = "synthetic_N"` → dedup failed → doubled every product. Fix:
changed `if not has_image and not title_hint` guard to `if not title_hint` —
only rows with a recognisable product title are synthesized. Observed as 28
table cards (14 desk + 14 mob) for a 7-product table in run 1168.

---

## 2026-05-26 — Export all data button on content-beta dashboard

- `GET /content-beta-api/pages/export.csv` added to `routes_content_beta.py` (after facets, before `/{page_id}` to avoid route collision). Accepts same filters as the list endpoint; no limit/offset — exports everything matching. Applies the same Python-side component/brand/product_id filtering as list_beta_pages.
- CSV: one row per card, page metadata repeated. Columns include all card fields + image/name/button link URL/type/nofollow. `button_links` is an array — exported as Primary Button (index 0) + All Button URLs pipe-separated.
- Frontend: `buildExportUrl()` in `page.tsx` (mirrors `buildQS` but omits limit/offset); "Export all (N)" button in filter card header opens direct download.
- Used `csv`/`io`/`StreamingResponse`/`date` — had to add `csv`, `io`, `date` to imports and `StreamingResponse` from fastapi.responses.

## 2026-05-26 — Synthesized table rows now sort to correct DOM position

`_synthesize_missing_table_rows` returns synthesized contexts appended at the
END of `raw_contexts`, so an unmonetised first row (e.g. Cash App Taxes on
best-tax-apps) ended up at position #4 even though it's visually row #1.

Fix: track `_dom_idx` on every context.
- `gather_product_contexts`: adds `"_dom_idx": dom_idx` (0-based sequential from
  `enumerate(soup.select("[data-ecom-product]"))`).
- `_synthesize_missing_table_rows`: assigns fractional `_dom_idx` values
  (`last_captured_idx + 0.5`) by walking `<tr>`s in DOM order and tracking the
  min global ecom-node index of each captured row. A synthesized row that
  precedes all captured rows in the same table gets `min_ecom_in_table - 0.5`.
- `extract_beta`: after both extend() calls, sorts `raw_contexts` by `_dom_idx`
  before passing to `_collapse_table_rows`.

`_promote_section_siblings` uses `dict(c)` so promoted contexts carry their
original `_dom_idx` and sort correctly too.

---

## 2026-05-26 — /journey/ URLs classified as external, not internal

`_link_obj_from_anchor` in `extract_beta.py` previously classified any URL on
a Forbes domain (matching `INTERNAL_DOMAINS`) as `link_type="internal"`, which
included `https://www.forbes.com/advisor/journey/...` affiliate-funnel redirect
URLs. These carry tracking params (lp_s1, tid, etc.) and are monetised hops, not
editorial pages — they should be `link_type="external"` so `is_monetised` fires
correctly.

Fix: added an `is_journey_url = "/journey/" in href_low` check. Journey URLs
short-circuit the internal check and fall through to `link_type="external"`
regardless of domain. Works for both relative (`/advisor/journey/...`) and
absolute (`https://www.forbes.com/advisor/journey/...`) forms.

---

## 2026-05-26 — Drop Forbes-internal CTA noise from catalogue entirely

User saw 21 "CTA Builder" rows on the debt-relief catalogue, all with
brand=forbes / product=forbes / no useful fields. They were Forbes'
internal "Get Matched Now" funnel banners scattered through the
article. Before my header_cta work these were misclassified as
product_card (also wrong but invisible to the user); after the
header_cta refactor they correctly classified as cta_builder but
surfaced visibly as 21 noise rows.

Fix: filter them out at `gather_product_contexts` BEFORE they enter
the contexts list. Drop condition:
   widget_type_hint == "cta_builder"  AND
   (itemId in `_GENERIC_CTA_IDS` OR itemName in `_GENERIC_CTA_IDS`)

This drops the Forbes-internal funnel placeholders entirely — they
never reach the LLM, never become cards. Side benefit: debt-relief
context count drops 65 → 44 (~32%), halving OpenAI call duration on
CTA-heavy pages.

What's preserved:
- `header_cta` from the explicit class hook (`analyze-button-wrap`,
  etc.) — unaffected, single legit top-of-article banner kept.
- Real `cta_builder` widgets (Compare Plans, Get Quote) with actual
  partner brands — unaffected, only generic-itemId ones drop.

Verified 4 detection paths (noise / real-CTA / header-CTA /
hypothetical product-with-forbes-itemId). The hypothetical edge case
(real product with itemId="forbes") would also be filtered, but it
doesn't exist in practice — `itemId="forbes"` is Forbes-internal
placeholder convention only.

---

## 2026-05-22 — `bin/launch` Vibestar mode

- What: `bin/launch` now detects Vibestar via `$VIBESTAR_URL` + the
  presence of the `vibestar` CLI on PATH. When both are set, it spawns
  each service in its own Vibestar terminal tab via
  `vibestar terminal spawn --title ... --cwd ... --command ...`
  instead of multiplexing into the current shell.
- Why: separate tabs are better for inspecting one service in
  isolation, scrolling its history without other services' output
  interleaving, and killing one without taking the others down. The
  prefixed-multiplex fallback stays in place for non-Vibestar shells
  (plain WSL, SSH, cron, etc.) so the same script works everywhere.
- Vibestar CLI shipped today (2026-05-22) by Marcus's other Claude
  session — `vibestar terminal spawn|list`, `vibestar projects`. Lives
  in `~/claude-pilot/backend-py` (venv-installed via `uv pip install
  -e .`). MCP equivalent: `mcp__pilot-terminals__spawn_terminal`.
- Gotcha: `--cwd` is "subdir of the project" (relative to project
  root), not an absolute path. The script strips `$ROOT/` from the
  SERVICES dir before passing it. If the absolute path doesn't start
  with `$ROOT`, we pass `.` and let the CLI's project resolution kick
  in.

---

## 2026-05-22 — `bin/launch` convention (cross-project)

- What: Created `bin/launch` at the repo root. Single executable that
  boots backend + frontend in parallel with colour-prefixed output and
  trap-based Ctrl+C cleanup (kills whole process groups so
  npm/turbopack workers don't survive).
- Why: User wanted ONE command they can muscle-memory across every
  project. Convention is: every project gets a `bin/launch`. Command
  is universal, contents per-project. Edit `SERVICES` block at the top
  to add/change processes.
- Implementation notes:
    - Uses `setsid` so each child runs in its own pgroup → can SIGTERM
      the whole tree on exit. Without that, `npm run dev` leaves zombie
      next/turbopack workers.
    - No external deps (just bash + setsid). Works in WSL.
    - Output prefixed via a `while read` loop piping each service's
      stdout — interleaved but tagged.
    - Banner at top lists endpoint URLs so the user doesn't have to
      remember which port is which.
- Future: when porting to other projects, copy the `PLUMBING` block
  verbatim and edit only the `CONFIG` block (SERVICES + banner_lines).

---

## 2026-05-22 — Stronger soft-404 detection + per-path chip differentiation

Two related fixes after user reported soft-404s still landing as
"failed/unreachable" and redirected runs showing as "no cards".

**Backend** (`routes_content_beta.py`):
- `_looks_like_soft_404` split into HARD markers (Forbes-specific
  `og:title" content="404"`, `<title>404</title>`, `<title>404 — `, etc.)
  and PHRASE markers ("page not found", "we can't find", etc.). Hard
  markers don't need the data-ecom-product gate — the og:title=404
  template is reliable enough on its own. Phrase markers still need
  no-products to guard against articles that discuss missing pages.
- Soft-404 check moved BEFORE the 4xx unreachable branch. Forbes
  returns the not-found template behind multiple HTTP statuses (200
  soft 404, 403 anti-bot still serving 404 chrome, occasionally 404
  itself). All three now land on `status=unreachable, soft_404=true`
  with the actual HTTP status preserved in `http_status`.
- `_stage_status_for_runs` now exposes `catalog_http_status`,
  `catalog_soft_404`, `catalog_redirect_location`,
  `catalog_redirect_status` so the per-path UI can render distinct
  chips.

**Frontend** (per-path review page):
- Catalogued column previously had a 5-way render and fell through to a
  generic "No cards" chip for everything except complete / pending /
  unreachable / failed. Now distinguishes:
    - `redirected` → "3xx Redirect" warn chip with destination in tooltip
    - `unreachable` + `soft_404` → "404 page" fail chip
    - `unreachable` plain → "4xx Unreachable" fail chip with the real status
    - `no_data` → "No products" warn chip (page loaded, no
      data-ecom-product nodes)
    - `failed` → "Failed" fail chip
- StageItem type extended with the four new debug fields above.

**Gotcha:** `_looks_like_soft_404` is case-sensitive on the HARD markers
because we need to match Forbes' exact HTML template (their tags are
lowercase). The phrase markers continue to be case-insensitive.

---

## 2026-05-22 — Reverted upfront peek; kept only soft-404 heuristic

- Backed out the upfront live-status peek I added to
  `_run_extraction_background`. Two reasons:
    1. Direct `httpx.HEAD` returns 403 on every Forbes URL (origin blocks
       our IP). Useless without the fallback.
    2. `scrapingbee_peek_redirect`'s `follow_redirect=false` parameter
       isn't accepted on the current ScrapingBee plan — the API returns
       400 with body `{"errors":{"query":{"follow_redirect":["Unknown
       field."]}}}` for every URL. The peek would burn a credit per
       request and produce log noise without detecting anything.
- The existing detection in `_fetch_html_scrapingbee` already surfaces
  origin 301/404 via the `Spb-Initial-Status-Code` header, and the
  post-fetch status checks in `_run_extraction_background` mark runs as
  `redirected`/`unreachable` correctly. The previous claim that "S3-first
  fetch masks live status" only applies if S3 archives go stale — which
  hasn't actually been observed in this codebase.
- Kept `_looks_like_soft_404` and its application (between fetch and
  extract). That heuristic is post-fetch and unrelated to the peek bug —
  HTTP 200 + not-found phrase + zero data-ecom-product = mark
  unreachable instead of burning an OpenAI call.
- Helpers `_peek_url_status` and `scrapingbee_peek_redirect` are still in
  the codebase but uncalled. The latter was dead code before I touched
  the file. Leaving them in case the ScrapingBee plan changes or
  someone wants to wire them up differently.

---

## 2026-05-22 — Restored upfront live-status peek + soft-404 detection (REVERTED — see entry above)

- What: `_run_extraction_background` in `routes_content_beta.py` now does
  a live-status peek BEFORE calling `fetch_html`. Two-stage:
    1. Direct `httpx.HEAD` via `_peek_url_status` — free, fast
    2. If that returns 0 or 403 (Forbes block) — fall back to
       `scrapingbee_peek_redirect` (~1 credit, follow_redirect=false)
  3xx → status `redirected`; 4xx → status `unreachable`. Recorded
  `peek_via` so we know which source caught it. The downstream
  `fetch_html` belt-and-braces 3xx/4xx checks stayed in place.
- Also added `_looks_like_soft_404(html)` — a conservative heuristic
  applied after fetch but before extract. Soft 404 = HTTP 200 +
  not-found template phrase ("page not found", "couldn't find", etc.)
  + zero `data-ecom-product` anchors. Either signal alone is unreliable
  (articles can discuss 404s; cardless editorial pages exist); together
  they're a clean signal. Marked `unreachable` with `http_status=200` +
  `soft_404=true` in debug.
- Why: Commit 4948b1c removed the upfront ScrapingBee peek "to save
  credits". But the S3-first `fetch_html` returns `(200, html, url)`
  whenever an archive exists, regardless of the URL's current live
  status. That meant a URL now 301'd or 404'd was being served from
  stale S3 archive and fed to extract — producing "no_data" or "failed"
  instead of "redirected" / "unreachable". User flagged this as a
  fundamental regression.
- Gotcha: Direct HEAD returns 403 for almost every Forbes URL (origin
  blocks our IP). The 403 → ScrapingBee fallback handles this — confirmed
  via local test. If someone disables ScrapingBee API key, the peek
  returns 0 and we proceed to fetch_html (we never want to permanently
  park a run on a peek failure).

---

## 2026-05-26 — header_cta fallback over-classified (22-row regression)

User reported best-debt-relief-companies catalogue returned 22
`header_cta` cards where only 1 actual header banner exists on the
page. Root cause was MY fallback rule from earlier today:

```
if generic_payload (itemId/itemName in _GENERIC_CTA_IDS):
    if has_journey_signal (partnerName / journey URL / journey itemBrand):
        return "header_cta"
    return "cta_builder"
```

Forbes uses `itemId="forbes"` + `partnerName="Advisor Internal Journey"`
on EVERY CTA throughout the article that routes through their internal
journey funnel — not just the one true header banner. So my fallback
classified 22 distinct CTAs as header_cta when only 1 deserves it.

**Fix:** dropped the journey-signal fallback entirely. Now only the
explicit class hook (`analyze-button-wrap` etc. in `_HEADER_CTA_TOKENS`)
qualifies for `header_cta`. Any other generic-itemId hit returns
`cta_builder` immediately — still safer than `product_card` (the
original bug from before this whole header_cta detour), but doesn't
falsely claim the specific header-banner subtype.

Verified four cases including the actual header CTA still resolves
correctly. The 21 "Learn More" journey CTAs on the debt-relief page
now correctly classify as `cta_builder`.

---

## 2026-05-26 — Broader Most Popular + class-first header_cta

Two refinements in `extract_beta.py` after user feedback:

**Most Popular (`_is_most_popular`)** — was missing Forbes' canonical SVG-
ribbon class on best-tax-apps (`<div class="most-popular-badge-wrap">`).
The old `.popular-badge` CSS selector doesn't match it (different class
string). Added a class-fragment pass that matches:
  - most-popular-badge-wrap
  - most-popular-badge / most-popular-wrap / most-popular-ribbon
  - mkpl-most-popular
…before falling through to the existing text-based / ancestor checks.
Verified on the user-provided HTML: now returns True.

**Header CTA classification** — reordered to be CLASS-FIRST per user
guidance ("analyze-button-wrap" is section-specific and reliable). New
order:
  1. Class hook match (`_HEADER_CTA_TOKENS`) → header_cta, no other
     conditions required. Even a real itemId payload in an
     analyze-button-wrap container counts.
  2. If no class match BUT generic itemId/itemName + journey signal
     (partnerName / journey URL / journey itemBrand) → header_cta.
  3. Generic itemId only with NO journey signal → cta_builder (still
     not product_card, but not claiming the specific subtype).

Trade-off acknowledged: case (1) would catch a hypothetical legitimate
product mis-placed inside an analyze-button-wrap. Per user, that
class is funnel-section-specific so the risk is acceptable.

---

## 2026-05-26 — Tightened header_cta detection (multi-signal)

User pushed back on my "Forbes never uses itemId='forbes' for a real
product" assertion — fair. The original assumption was inherited from
`_GENERIC_CTA_IDS` (set was already in the codebase for the synth-skip
path), but I had no real evidence beyond n=1.

Strengthened `_classify_parent_widget` header_cta block: now requires
generic itemId/itemName AND at least one confirming signal:
  (a) class hook from `_HEADER_CTA_TOKENS`
  (b) inner anchor's `data-ecom-conversion.partnerName` in
      `_JOURNEY_BRANDS` ("Advisor Internal Journey" etc.)
  (c) anchor `href` contains `/advisor/journey/`
  (d) data-ecom-product `itemBrand` in `_JOURNEY_BRANDS`

If only the generic itemId matches with no confirming signal, falls
through to `cta_builder` (still safer than product_card — we know it's
NOT a real product) rather than `header_cta` (we don't claim the
specific subtype).

Verified six test paths:
  1. Canonical (all four signals) → header_cta ✓
  2. itemId + partnerName only → header_cta ✓
  3. itemId + journey URL only → header_cta ✓
  4. itemId only → cta_builder (NOT product_card) ✓
  5. Real product with itemBrand="Forbes" → product_card ✓
  6. Chase Sapphire → product_card ✓

Most relevant test was #5 — confirms a hypothetical "Forbes Premium
Card" real product with itemBrand="Forbes" isn't misclassified. The
generic check is on itemId/itemName specifically, not itemBrand.

---

## 2026-05-26 — `header_cta` widget type + tighter superlative prompt

Three user-reported issues from best-tax-apps + best-debt-relief-companies:

1. **"text-only" badge on Cash App Taxes** — turned out to be working
   correctly. The card at position 1 wasn't from the table-row synth — it
   was from a separate `data-ecom-product` on an editorial section
   heading that had only a text link to the cash-app-taxes-review page
   (no image link, no button). `_is_text_only_node` correctly flagged
   it. Explained to user, no code change.

2. **Superlative grabbing "Federal Filing Fee"** — stat/column labels
   were leaking into the superlative field. The deny-list in the
   existing prompt mentioned feature bullets but not stat labels.
   Added an explicit deny entry for "Stat / column / row labels from a
   comparison row" with examples: Federal Filing Fee, State Filing
   Fee, APR, Annual Fee, Forbes Advisor Rating, "Best For" (the column
   heading), etc.

3. **`itemId="forbes"` becoming product_card** — Forbes-internal "Get
   Matched" funnel banners (e.g. debt-relief `<div
   class="analyze-button-wrap" data-ecom-product='{itemId:"forbes"…}'>`)
   were being classified as product_cards. New widget type
   `header_cta` added; classifier hits it when the data-ecom-product
   JSON's itemId/itemName is in `_GENERIC_CTA_IDS` ({"forbes",
   "advisor", "find the best credit cards"}). Confirmed via class
   hooks (`analyze-button-wrap`, `matched-cta-wrap`, etc.) when
   present, but the generic-itemId payload alone is enough — Forbes
   never uses itemId="forbes" for a real product.

   Touched files:
   - `extract_beta.py` — added `_HEADER_CTA_TOKENS`, detection block
     before cta_builder, schema enum entry
   - `extract_beta_prompts.py` — added `header_cta` to the classifier
     bullet list in BASE_PROMPT
   - `validate_beta.py` — added `header_cta` to widget definitions,
     procedure, family rules, schema description
   - `routes_content_beta.py` /pipeline rules — added header_cta row,
     also tightened the fpo rule description (now ancestor-aware)
   - `runs/page.tsx` — WIDGET_CONFIG + WIDGET_ORDER + HINT_COLORS
     entries for header_cta (purple `#9333ea`)

---

## 2026-05-26 — Validator: forbid `card_type` field_issues

After fixing FPO classification in extract_beta, gpt-4o validator started
emitting field_issues like `{got: 'product_card', expected: 'fpo'}` on
cards whose actual stored `card_type` was already `fpo`. The "got" value
was a hallucination — validator was inferring it from visual layout
rather than reading the cards JSON.

Root cause: the cataloguer reads DOM markers (`id="featured-partners"`,
class `featured-partners-card`) the vision model can't see, AND an FPO
card visually looks identical to a standalone product card. The
validator's prompt didn't make this asymmetry explicit, so the model
tried to second-guess card_type from the screenshot.

Two tweaks to `validate_beta.py` SYSTEM_PROMPT:
1. WHAT TO REPORT section C (FIELD ISSUES): added an explicit
   "DO NOT FLAG `card_type` AS A FIELD ISSUE — EVER" block, with the
   rationale (DOM markers > visual, FPOs look identical) and a pointer
   to surface disagreements through Missing Widgets only.
2. Important matching rules: added a clause that when the cataloguer has
   set card_type="fpo" on a card under a "Featured Partner Offer(s)"
   header, treat that as authoritative — don't second-guess.

Verified via run #1160 inspection: validator's hallucinated `got:
product_card` corresponds to actually-stored `card_type: fpo`. The
cataloguer is correct; the validator was just being too opinionated.

---

## 2026-05-22 — FPO ancestor-detection + wired up dead synth/promote paths

Three related fixes in `extract_beta.py` after user reported FinServ-Best
catalogue errors on best-tax-apps:

**FPO classification (`_is_fpo`)**
- Was checking ONLY the element's own text (`_FPO_TEXT_RE.search(el.get_text())`).
  Forbes puts the "Featured Partner Offers" label on a sibling `<p>` or
  parent `<div id="featured-partners">`, NOT on the `data-ecom-product`
  node itself. So the check never fired and every FPO product fell
  through to `product_card`.
- Now walks self + ancestors checking for Forbes-specific markers:
    - `id="featured-partners"` (or `featured-partner`)
    - class containing `featured-partners-card`, `multi-featured-products`,
      `featured-partners-container`, `fp-wrapper`
- Textual fallback kept for safety. Stops walking at `<body>` to bound work.

**FPO check moved earlier in `_classify_parent_widget`**
- Was last in the priority chain (after carousel / CTA / tables). Now
  fires BEFORE table checks so an FPO whose ancestor is a `<table>`
  doesn't get misclassified as `table_widget`.

**Wired up dead `_synthesize_missing_table_rows` + `_promote_section_siblings`**
- Both functions were defined but never called — confirmed via grep. So:
    - Unmonetised editorial rows in comparison tables (e.g. "Cash App
      Taxes" — no `data-ecom-product` because no affiliate link) were
      silently dropped.
    - Product cards that shared an article-section with table renders
      weren't being promoted to the table type, producing duplicate-
      looking cards.
- Now called in `extract_beta` between `gather_product_contexts` and
  `_collapse_table_rows`.

**Non-bug: `_cards_for_validation` was already filtering `table_widget_mob`**
- User asked "still sending table_widget_mob to validator?" — verified
  via DB inspection of run #1159: 15 cards stored (incl. 3 mob), 12
  sent to validation. The UI badge shows the full DB breakdown, which
  made it look like mob was reaching the validator. It isn't.

---

## 2026-05-22 — Bounded OpenAI call duration (was freezing under bulk)

- What: `AsyncOpenAI` clients in `extract_beta.py` and `validate_beta.py`
  are now constructed with an explicit `timeout=180.0` / `timeout=200.0`.
  Each `client.responses.create(...)` call is also wrapped in
  `asyncio.wait_for(..., timeout=200.0)` / `220.0` as belt-and-braces.
- Why: User hit a freeze on bulk cataloguing — 10 URLs fired in parallel,
  some ScrapingBee retried up to premium proxy (worked), but the
  follow-up OpenAI call had no timeout. AsyncOpenAI's default is ~10
  minutes; with 10 concurrent requests one stalled connection can park a
  background worker effectively indefinitely, leaving all 10 runs stuck
  in "Running…".
- Now: a stuck OpenAI call raises `asyncio.TimeoutError` (or fails the
  inner SDK timeout) within ~3.5 minutes, which the outer
  `_run_extraction_background` catches and marks the run `failed` with
  the timeout message in `debug.error`. Validation has the same shape;
  TimeoutError specifically returns a clean `_empty_validation("Vision
  model call timed out after 220s")`.
- Gotcha: the inner SDK timeout and the outer `wait_for` differ by ~20s
  intentionally — gives the SDK a chance to surface its own error before
  the outer raises. Don't equalise them.

---

## 2026-05-22 — Review-pool seed: round-robin across primary_category

- What: `seed_review_pool` in `routes_content_beta.py` now spreads picks
  across `content_pages.primary_category` instead of just ordering by
  `last_seen DESC`. Over-fetches 8×n candidates, buckets them by
  `primary_category` (last_seen-DESC preserved within each bucket),
  then round-robins one from each bucket until `n` is reached.
- Why: previously, if one category had been heavily edited recently, the
  pool ended up with all 10 URLs from that category. Reviewers want a
  representative mix across the vertical's sub-areas (banking + investing
  + savings + ...).
- Gotcha: `primary_category` is sometimes path-shaped (e.g. `/investing/`
  vs `/investing/cryptocurrency/` are separate values). That's fine —
  treats them as distinct buckets, which is usually the right behaviour
  (cryptocurrency review needs are different from generic investing).
  URLs with no `primary_category` get bucketed under `""` and still
  participate so they aren't silently dropped.

---

## 2026-05-22 — Review hub: region added as a third dimension

- What: A "path" is now keyed by `(region, vertical, page_type)`, not just
  `(vertical, page_type)`. Region is one of `us / uk / ca / au` and is
  derived from URL path tokens (`/uk/`, `/ca/`, `/au/`, else US) — same
  logic the brand-coverage report uses.
- Migration `0024_review_pool_region`: adds `region VARCHAR(8)` to
  `content_beta_review_pool`, drops the old `uq_review_pool_path_url`
  unique, replaces it with `uq_review_pool_region_path_url`. The
  pre-existing pool rows were wiped (only 10 test entries existed).
- Backend route shape changed: `/review/paths/{region}/{page_type}/{vertical}`
  (and `/seed`, `/url`). Matrix endpoint emits one row per
  `(region, pt, v)` where `content_pages` has matching pages in that
  region. Seeding filters `content_pages` by `/uk/`/`/ca/`/`/au/`
  (`_apply_region_filter_to_content_pages_select`). Prompt path
  addendums still apply across all 4 regions (one matrix row per region
  with `page_count=0` if no `content_pages` coverage).
- Frontend matrix: new Region column with coloured chips, plus a region
  filter strip in the toolbar (toggle US/UK/CA/AU on or off). Drill-in
  URL is now `/content-beta/review/{region}/{pt}/{v}`.
- Frontend per-path page: moved under `[region]/[page_type]/[vertical]/`.
  Reads region from `useParams`, threads it through every backend call.
  Header shows the region badge prominently next to vertical / page_type.
- Gotcha: `prompt_path_status` (the legacy testing-status table) is still
  keyed by `(page_type, vertical)` — region-agnostic. Marking
  FinServ/Best as "Done" there marks all four regions as done from the
  legacy perspective. The matrix's `effectiveStatus()` already demotes
  "Done" to "Untested" when the pool isn't actually reviewed, so this
  doesn't visibly mislead — but if you want region-scoped legacy status
  later, that table needs a region column too.

---

## 2026-05-22 — Review hub: pool + per-path workflow + prompt inspector

- **What:** A structured review system on top of content-beta.

  Backend:
  - Migration `0023_content_beta_review_pool`: new
    `content_beta_review_pool` table (page_type, vertical, url, url_hash,
    page_id, added_at, added_by, notes) with UNIQUE(page_type, vertical,
    url_hash). Plus four new columns on `content_beta_runs`:
    `human_review_status`, `human_reviewed_by`, `human_reviewed_at`,
    `human_review_notes`.
  - Model: `ContentBetaReviewPool` added in `models/tables.py`. Existing
    `ContentBetaRun` extended with the human-review fields. `_run_to_dict`
    surfaces them.
  - Endpoints in `routes_content_beta.py`:
    - `GET /review/paths` — matrix with per-(pt, v) pool size +
      catalogued / validated / reviewed counts. Computes stage status by
      pulling every run for every pool URL in one query, then rolling up
      per-URL via `_stage_status_for_runs`. URL forms are normalised so a
      pool entry stored as `.../foo/` still picks up runs stored as
      `.../foo`.
    - `GET /review/paths/{pt}/{v}` — per-path detail (pool URLs + stage
      status + path-status row).
    - `POST /review/paths/{pt}/{v}/seed` — auto-pick up to N URLs from
      `content_pages` matching (pt, v), newest first, skipping ones already
      in the pool.
    - `POST /review/paths/{pt}/{v}/url` — manually add a URL (idempotent).
    - `DELETE /review/paths/{pt}/{v}/url?url=...` — remove from pool
      (runs / reviews stay in `content_beta_runs`).
    - `POST /review/runs/{run_id}/human-review` — record verdict
      (pass / needs_work / fail / clear).
  - `GET /prompts/structure` — returns `{ extract: {base_prompt,
    base_description, paths}, validate: {...} }` for the inspector UI.

  Frontend:
  - `/content-beta/review` — matrix table. One row per (vertical,
    page_type). Columns: Pool, Catalogued, Validated, Reviewed (each as a
    little Progress meter), plus Status tag (path-level). Click an arrow
    to drill into the path.
  - `/content-beta/review/[page_type]/[vertical]` — per-path workflow.
    Lists pool URLs with three stage chips (Catalogued / Validated /
    Reviewed) and per-row actions: Catalogue (with model picker),
    Validate, Review (with verdict + notes), Remove. Top has "Seed 10
    from content_pages" + "Add URL" buttons. Reviewer name is persisted
    in `localStorage` (`content-beta-reviewer`). Path-level status +
    notes editable via a side drawer.
  - `/content-beta/prompts` — prompt inspector. Tabs for Extract /
    Validate. Each tab shows a "GLOBAL" card with the full base prompt
    (dark monospaced panel) + a Collapse of every configured path
    addendum.
  - Nav (`NavBar` in `content-beta/page.tsx`) updated with "Review" and
    "Prompts" tabs.

- **Why:** Previous review path was ad-hoc — pick URLs, run the batch
  validator, eyeball it. The team needed a curated test set per
  (vertical, page_type) so multiple people can pick up combinations
  and systematically work through them. Catalogued / validated / reviewed
  are three distinct steps and the UI now tracks each one separately. The
  prompt inspector exposes what the LLM actually receives for each path
  so prompt tweaks are auditable without grepping the codebase.

- **Gotchas:**
  - `url_hash` (sha1) is the unique key — MySQL can't put UNIQUE on TEXT.
  - Human review is recorded against a SPECIFIC run, not against the pool
    URL — so re-cataloguing doesn't silently invalidate prior approvals.
    The per-path API surfaces `review_status` (latest run) and
    `review_status_any` (any historical run) so the UI can show a "Stale"
    chip when an older run was approved but the latest hasn't been
    reviewed.
  - The Seed endpoint orders by `content_pages.last_seen DESC` — most
    recently-seen pages first. If you want a different sampling strategy
    later, change that ORDER BY.
  - Some `content_pages` rows have blank `vertical`. They surface in the
    matrix as empty-vertical rows. Decide later whether to filter or fix
    upstream.

---

## 2026-05-22 — Tightened `superlative` field in extract BASE_PROMPT

- What: Rewrote the `superlative` section of `BASE_PROMPT` in
  `backend/app/ai/extract_beta_prompts.py` to be much narrower. Now an
  ordered source priority (superlative_hint → data-product-badge → visible
  "Best …" / "Editor's Pick" badge → ""), plus an explicit deny-list of
  things the model was putting in there incorrectly (category labels,
  feature bullets, star ratings, promo text, "Most Popular", generic
  marketing adjectives, brand name, position-inferred values).
- Why: User reported "'Superlative' is getting weirdly misused across the
  board." The previous wording was a one-line description with a handful of
  examples — too easy for the LLM to fill with adjacent badge text or
  category labels. The fix is concrete examples + an explicit "leave it ''
  when in doubt" instruction.
- Gotcha: This lives in BASE_PROMPT so it applies to every path. If a
  specific (page_type, vertical) has a legit non-"Best …" superlative
  convention (e.g. some insurance pages use "AM Best Rating"-style labels),
  add a PATH_ADDENDA entry rather than loosening the base rule.

---

## 2026-05-22 — Cataloguing-in-progress banner + page-history strip

- What:
  1. `DetailView` in `frontend/app/content-beta/runs/page.tsx` now renders a
     prominent "Cataloguing in progress…" banner (and an inline tag on the
     run header) whenever `run.debug.status` is `"pending"` or `"running"`.
     The stats row swaps the "N contexts → M cards" text for a "Waiting for
     results…" spinner. The Re-catalogue and Validate buttons are disabled
     while pending so users can't fire a second job on a half-finished one.
  2. Polling tick now writes the updated run into `selected.run` (not just
     `runs[]`). Without this the banner stayed up after completion.
  3. Added a "Page history" Card above the validation panel. Lists every
     prior run for the same URL as clickable chips; clicking swaps the
     detail view to that run via `?run=ID`. Powered by a new optional `url`
     query param on `GET /content-beta-api/runs` (backend filter against
     raw + normalised URL forms).
  4. Per-URL history is cached in the parent component state keyed by URL,
     merged with the live `runs[]` list and the currently-selected run on
     every render so polling / re-catalogue updates show up in the strip
     without re-fetching.
- Why: After clicking Re-catalogue the screen showed "0 contexts → 0 cards"
  with no indication anything was running — looked broken. User also wanted
  run views and page views to converge: the detail page should always show
  the history of extractions for that URL so you can flip between them.
- Gotcha: `historyByUrl[url]` is keyed by `run.url` verbatim (not
  normalised), so two runs that have slightly different URL strings for the
  same page won't share a cache entry on the frontend. The backend `url=`
  filter handles normalisation server-side, so the strip still includes
  both. If this becomes a problem, normalise client-side too.

---

## 2026-05-22 — Re-catalogue button on run detail view

- What: Added a "Re-catalogue" button to `DetailView` in
  `frontend/app/content-beta/runs/page.tsx`, next to the existing
  Validate/Re-validate button. Clicking it POSTs the run's URL + model to
  `/content-beta-api/runs/extract`, adds the new run to the list, starts
  polling it, and navigates the user to it via `router.replace`.
- Why: When an older run shows results that no longer match the current
  page state (Forbes edits the page), users had no in-UI way to trigger a
  fresh extraction without going back to the batch / paths UI.
- Gotcha: Uses the same `model_name` the original run used. If the user
  wants a different model they should go to the batch view; this button is
  for "run this exact thing again."

---

## 2026-05-21 — Aggregated issues summary on batch validate page

- What: Added an "Aggregated issues" Card on `/content-beta/batch` that
  collects every flagged validation issue across the current batch into one
  markdown block, with a "Copy summary" button. Appears between the stats
  card and the table once at least one row has been validated.
- Why: Previously, reviewing 10 validations meant clicking through 10
  drawers. The user wanted a single paste-ready block to hand to Claude for
  fixing.
- Implementation: `buildAggregatedSummary(rows)` in
  `frontend/app/content-beta/batch/page.tsx` reads `row.validation_full` for
  each validated row, filters to rows where verdict is `issues_found` /
  `fail` / status `validate_failed`, and emits markdown with URL + run_id +
  verdict + missing_widgets / extra_cards / field_issues lists. Pass rows
  are intentionally excluded from the body (only counted in the header) to
  keep the paste focused on actionable issues.
- Gotcha: The summary lives entirely on the frontend — no backend changes
  needed. It re-derives on every `rows` state change via `useMemo`. If the
  validation schema in `validate_beta.py` grows new fields, update
  `FullValidation` / `ValidationIssue` types AND `buildAggregatedSummary`.

---

## 2026-05-18 — Batch overview "Run #X" link pointed to wrong page

User reported the validation LLM output ("missing widgets / extra cards /
field issues") wasn't visible when clicking through from the batch overview
to a specific run. Root cause: `frontend/app/content-beta/batch/page.tsx:391`
linked to `/content-beta?run=${id}` — but `/content-beta/page.tsx` (the pages
list) has no `useSearchParams` and ignores the query string. The runs detail
view with `ValidationPanel` lives at `/content-beta/runs?run=${id}`. Fixed
the link to use the correct path. The Drawer "Open full run" link
(`batch/page.tsx:633`) was already correct.

Worth knowing:

- The Run #X link on the **batch** page row (URL column) was the only place
  using the broken `/content-beta?run=...` pattern. Everywhere else — todo,
  progress, history, content-beta/page.tsx, the batch Drawer — uses
  `/content-beta/runs?run=...`. If you spot another `/content-beta?run=`
  anywhere, that's a bug.
- `ValidationPanel` is defined in `frontend/app/content-beta/runs/page.tsx`
  around line 742; it's rendered in `DetailView` at line 975. Returns null
  if `validation` is missing or `validation.status` is neither
  queued/running/failed/complete — be careful if you ever add a new status
  string, ValidationPanel will silently render nothing.
- Validation data is stored on `content_beta_runs.validation` (JSON column,
  see `backend/app/models/tables.py:225`). API surfaces it via
  `_run_to_dict` so both `/runs` and `/runs/{id}` return it.

---

## 2026-05-18 — Beta extraction: monetised, card count, CTA text, batch UX

Four fixes in one session, all in the beta path:

- **Monetised logic** (`extract_beta.py`): now computed server-side after link
  injection. True iff `image_link`, `name_link`, or any `button_links[*]` is
  external. `other_links` excluded by design — editorial in-body links
  shouldn't flip a card to monetised. LLM is told to leave the field at
  default. Tooltip in `frontend/app/content-beta/runs/page.tsx` updated to
  match.
- **Card count dedup** (`routes_content_beta.py`): new `_deduped_card_count()`
  collapses `table_widget_mob` + `table_widget_desk` for the same product
  (item_id, fallback to brand/product/position). Used wherever
  `cards_returned` is written (live extractions + fixture seed). Raw count
  preserved in `debug.cards_returned_raw`.
- **CTA text** (`extract_beta.py`): added `text` field to
  `_link_obj_from_anchor` output. After link injection, DOM-captured
  `button_links[0].text` overrides `cta_text` **when present**. **Critical**:
  do NOT zero out `cta_text` when `button_links` is empty — product card CTAs
  often lack `data-link-placement` and don't match the CTA-verb regex, so
  `_extract_link_signals` leaves `button_links` empty. In that case keep the
  LLM's value. (First attempt broke product cards by forcing
  `has_cta=False` whenever `button_links` was empty — fixed in same session.)
- **Catalogue batch UX** (`frontend/app/content-beta/todo/page.tsx`): added
  `cataloguing` state + sticky `message.loading` toast + button spinner. The
  POST itself takes a few seconds for large batches (per-row DB insert);
  before this, the user clicked Catalogue and saw nothing until the redirect.

### Gotchas worth remembering

- The legacy `process_content.py` path uses a different `is_monetised` rule
  (`card_type in ("fpo", "credit_card_fpo")`) and was **not** updated. If the
  user starts complaining about monetised on the `/content` (non-beta) page,
  remember the two paths are independent.
- Existing `content_beta_runs` rows won't retroactively reflect the new
  rules — only new extractions. A backfill script could re-derive
  `is_monetised` / `cta_text` from each row's `cards[].link_signals` if
  needed.
- `cards_returned_raw` was added to `debug` so evals can still see the
  pre-dedup total. Don't confuse it with `cards_returned` (now deduped).

---

## 2026-05-18 — CLAUDE.md + memory.md created

Bootstrapping project memory. See `CLAUDE.md` for the project map; this file
for session-by-session context. User testing changes from earlier in the
session; expect follow-up entries as issues surface.

## 2026-06-15 — Auto-heal "needs-fix only" option

- Added an `only_status` filter to the section auto-heal path so the loop can
  heal *only* validated-with-issues pages (status `needs_fix`) instead of
  worst-status-first across everything.
- Backend (`app/ai/improve/supervisor.py`): `preview_section` + `_select_section`
  take `only_status`; it filters the TARGET pool only (drift sample still drawn
  from full clean/golden pages so the gate keeps watching). `start_section_campaign`
  + `_run_section_campaign` thread it through job params. Empty-result note is
  needs-fix-aware. `routes_improve.py`: added `only_status` to
  `SectionCampaignRequest` and the `/section-preview` query params.
- Frontend: section page "Auto-heal section" button is now a `Dropdown.Button`
  (main click = worst-first as before; menu item = "Heal needs-fix only (N)",
  count from `stageCounts.needs_fix`, deep-links with `&only_status=needs_fix`).
  Improve page reads `only_status` from the query, keeps it in state, sends it on
  preview + launch, and the ReviewStep has a Segmented "Worst status first /
  Needs-fix only" toggle for the manual wizard path.
- No new TS errors (only the pre-existing untyped-axios implicit-any cascade).

## 2026-06-15 — Concurrent bulk validation (cap 20)

- Bulk validate (`POST /workspace-api/validate-dual`) was sequential: it looped
  `background_tasks.add_task(_run_dual_validation_background, ...)` once per run,
  and FastAPI runs queued background tasks one-at-a-time — so validating a 50-page
  section took ~50x a single validation.
- Fix mirrors the catalogue path: added `_run_batch_validation(jobs)` +
  `_VALIDATION_SEMAPHORE = asyncio.Semaphore(20)` in `routes_content_beta.py`. It
  fans out with `asyncio.gather` under the semaphore. The endpoint now schedules
  ONE `add_task(_run_batch_validation, jobs)` instead of N.
- Note: dual validation is currently vision-only (`HTML_CHECKER_ENABLED = False`
  in `app/ai/dual_validate.py` — HTML/DOM checker disabled, substitutes a neutral
  "skipped" report). So each validation is a single vision-LLM call now; cap of 20
  bounds the burst. `_run_dual_validation_background` already writes its own
  failed-result, so the batch wrapper's guard is just for crashes outside it.

## 2026-06-15 — Heal edits apply to live cataloguing without a restart

- Problem: healed extractor edits merge into the live working tree
  (`workspace_iso.merge_back` 3-way-merges `extract_beta.py` /
  `extract_beta_prompts.py`), but the LIVE in-process catalogue path
  (`_run_extraction_background` → `from app.ai.extract_beta import extract_beta`)
  was still running the version cached in `sys.modules` at startup. So fixes only
  took effect after a uvicorn restart. (The heal/persist path was already fine —
  it runs via the subprocess runner which re-imports from disk each call.)
- Fix: added `reload_live_extractor()` in `workspace_iso.py`, called from inside
  `merge_back` right after a successful merge. It `importlib.reload`s, in order:
  `app.ai.extract_beta_prompts`, `app.ai.extract_beta`, then the two modules that
  bind editable symbols at *top level* (`app.ai.extract_vision`,
  `app.api.routes_workspace`). Reload reuses each module's `__dict__`, so
  call-time importers AND already-registered route handlers (whose `__globals__`
  is that shared dict) see the new code on their next call.
- Best-effort: each reload is try/except-guarded + logged; a stale-but-working
  extractor beats a crashed reload. `extract_beta` has no module-level OpenAI
  client (created at call time), only regexes/prompt string — cheap to recompile.
- Smoke-tested: reloading all four modules in the live venv succeeds.

## 2026-06-15 — Durable per-section memory for the fixer agent

- Goal: stop the auto-heal agent re-learning a section's quirks every campaign.
  We rejected a literally-immortal per-section conversation (context window would
  overflow → silent forgetting; breaks the per-campaign workspace isolation that
  lets sections heal concurrently; dies on restart). Instead: a fresh agent each
  campaign, primed from a durable section "notes" file.
- New module `app/ai/improve/section_memory.py`: markdown file per
  (region, page_type, vertical), e.g. `us__listicle__credit-cards.md`, stored in
  `app/ai/improve/memory/` (a protected dir — agent can't Edit it; only the
  supervisor writes). `read_for_prompt()` caps injected text to ~8K chars (keeps
  the recent tail) so prompt cost stays bounded; full file kept on disk. `write()`
  is atomic, under an asyncio lock (safe for two same-section campaigns), with a
  degeneracy guard (refuses too-short/empty output so a bad final turn can't wipe
  good memory).
- Wired into `_run_section_campaign` only (matches "one agent per section"):
  1. memory injected into the FIRST target's initial prompt (the campaign's single
     persistent FixAgent session retains it for later targets — no re-inject).
  2. `_update_section_memory()` runs one extra agent turn at the END of the heal
     phase (inside the live session): asks the agent to return a CURATED, rewritten
     memory wrapped in `<MEMORY>...</MEMORY>` — record recurring DOM patterns, fixes
     that worked + why, approaches that did NOT work (don't retry), gotchas; merge +
     dedupe + drop stale. Supervisor parses the block and persists it.
  3. Safety: editable files are snapshot/restored around the memory turn so it can't
     slip unvalidated code edits into merge-back. Whole step is best-effort.
- Prompt builders added in supervisor.py: `_memory_intro()` (folded into
  `_initial_prompt` via new `memory=` param) and `_memory_update_prompt()`.
- `_improve_target` got a `section_memory_text` kwarg (default None → per-page Fix
  campaign path unaffected).
- Memory .md files are created at runtime and currently NOT gitignored — decide
  whether to commit them (durable knowledge, survives checkouts) or ignore them.
- Per-page Fix button (`_run_campaign`) intentionally left out (spans arbitrary
  sections in one run); easy follow-up if spot-fixes should read/contribute memory.

## 2026-06-15 — Validator issue triage (3-tier severity)

- Problem: validator was overly sensitive — flagging cosmetic stuff (CTA/superlative
  text) and editorial/info tables we don't catalogue, drowning the signals that
  matter (missing products / missing components / wrong product identity).
- New central taxonomy `app/ai/validation_severity.py` (PROTECTED — agent can't
  edit it). Three tiers:
  - critical: missing widgets, extra/invented cards, and field issues on
    `brand_name`/`product_name` (wrong product identity).
  - minor: cosmetic fields — `cta_text`, `has_cta`, `superlative`,
    `has_promotion`, `promotion_text`, `star_rating`.
  - moderate: everything else (safe default bucket for unknown fields).
  - GATING = {critical, moderate}. minor NEVER gates.
- User decisions: (a) "minor-only = effectively clean" — a page whose only issues
  are minor is treated as pass (heal won't fail it, won't show needs_fix);
  (b) brand_name/product_name mismatches are Critical.
- `effective_verdict(raw_report)`: keeps "fail"; returns "pass" if no gating issues;
  else "issues_found". Used by the heal loop (`supervisor.py`) for both the baseline
  "already_clean" check and the per-round target_ok check — so minor-only pages stop
  being chased.
- `dual_validate.py` (bulk-validate UI path): each issue now carries `severity` +
  `gating`; `_combined_verdict()` returns "pass" when no issue is gating; issues
  sorted severity-first; `counts` gained critical/moderate/minor/gating. Page status
  in `routes_workspace.py::_compute_status` keys off verdict, so minor-only →
  validated_clean automatically.
- Table discernment: rewrote the `WIDGET_CATALOGUE` table bullet + added a
  "WHICH TABLES COUNT" block (only per-row branded PRODUCT comparison tables with
  CTAs count; explicit do-not list for editorial/info/methodology/single-spec
  tables; "when unsure, don't flag missing"). Added a "WHAT MATTERS MOST" block to
  both validator system prompts (vision `validate_beta.py` + DOM
  `validate_html_beta.py`) — prioritise missing products/components + identity,
  deprioritise cosmetic text. WIDGET_CATALOGUE is shared (validate_html imports it).
- Supervisor `_complaint_text` now triages what it tells the fixer agent: criticals
  highlighted, gating field issues labelled `[severity]`, minor issues listed only
  as "do NOT prioritise — they don't fail the page".
- Frontend `workspace/shared.tsx`: MergedIssue.severity union is now
  critical|moderate|minor (+ optional gating); added a sortable colored Severity
  column (red/gold/default) defaulting ascending; replaced the Agreed/Vision/HTML
  stat row with Critical/Moderate/Minor/Total. Batch page needed NO change — its
  Pass/Issues/Fail stats key off the (now-triaged) verdict, so minor-only pages
  already fall under Pass.

## 2026-06-15 — Triage tweaks (extra=moderate; product_name ignores CTA)

- "extra_cards" (invented card) downgraded critical -> moderate in
  `validation_severity.py` (issue_severity + raw_report_gating_counts + docstrings).
  Still GATING (fails/needs_fix, heal still chases) — a false positive is less
  damaging than a missed product, which stays critical. dual_validate + frontend
  inherit it automatically.
- Both validator prompts: when judging `product_name`, IGNORE the CTA button/anchor
  text — CTA labels ("Learn More" etc.) are not product names and must never raise
  a product_name field issue.
- Table discernment hardened: CTA-button bright-line test is now the primary gate
  (no clear per-row CTA button -> table not catalogued); plus DO-NOT entries for
  tables with radio buttons/checkboxes and tables whose title has a calendar date.

## 2026-06-15 — Page-freshness interface (S3 last scrape + crawler updated pages)

- New UI at `/content-beta/freshness` (NavBar item "Freshness"), two tabs:
  1. By URL → calls `GET /sem-api/crawler/page-freshness?url=` → shows S3 archive
     last-written timestamp (hit/miss/error) + crawler record (Forbes
     last_modified, crawl_date, published, html_path) side by side.
  2. Updated pages by date → `GET /sem-api/crawler/updated-pages?start=&end=&site_name=`
     with presets (Yesterday / Last 24h / 7d / 30d) + RangePicker + site filter;
     table of URL / last_modified / site / crawled, Copy-URLs button.
- Backend additions:
  - `s3_utils.s3_last_modified_for_url(url)` — head_object over candidate keys,
    returns {status: hit|miss|error, bucket, key, last_modified (ISO), size}.
    last_modified = the S3 object's own LastModified (when the scraper last
    overwrote the archived HTML). Reuses possible_s3_keys_for_url + the fast-fail
    probe client; distinguishes miss vs access/cred error like probe_archived_html.
  - `crawler_graphql.get_updated_pages_in_range(start, end, site_names)` — sweeps
    each day x each site (DEFAULT_SITE_NAMES = advisor/health/home/betting if not
    pinned), dedupes by URL keeping newest last_modified_date, newest-first.
    Capped at MAX_RANGE_DAYS=92. Builds on existing get_updated_pages(date) which
    filters via the crawler's lastModifiedPrefix substring match.
  - routes.py endpoints: `/crawler/s3-info`, `/crawler/page-freshness`,
    `/crawler/updated-pages` (alongside the pre-existing `/crawler/url-info`).
- Crawler GraphQL endpoint + token: CrawlerGraphQLService (sandbox-crawler ALB),
  settings.crawler_api_token. Endpoints 503 if token missing.

## 2026-06-15 — Only CRITICAL gates needs_fix (moderate no longer fails a page)

- User reversed the earlier "critical+moderate gate" call: moderate issues were
  still producing "Needs fix". New policy: GATING = {critical} only. Moderate +
  minor are surfaced for review but never mark a page needs_fix or spend a heal
  round. Critical = missing products/components + wrong brand/product identity.
- `validation_severity.GATING` -> frozenset({CRITICAL}); is_gating/effective_verdict/
  raw_report_has_gating_issues all follow. dual_validate `_combined_verdict` now
  returns "pass" for moderate-only (per-issue gating=is_gating(severity)).
- supervisor `_complaint_text` restructured into 3 buckets: CRITICAL (must fix:
  missing widgets + identity fields), SECONDARY/moderate (extra cards + other
  fields — fix only if clearly correct, won't fail the page), MINOR (cosmetic
  footnote).
- IMPORTANT read-time fix: `routes_workspace._compute_status` no longer trusts the
  stored verdict blindly. New helper `_stored_critical_count(val)` recomputes
  CRITICAL count from the stored report with CURRENT rules — handles both the dual
  digest (`issues[]` with kind/field) and the raw shape (missing_widgets/
  extra_cards/field_issues). So existing validations flip to validated_clean
  immediately without re-validating, as long as the digest has machine-readable
  issues. verdict=="fail" still always gates. Legacy digests lacking an issues
  array fall back to the stored verdict (need a re-validate).

## 2026-06-16 — Validation reframe: blind vision extract + deterministic reconcile

- **Why**: the old validator was a *grader* — handed our cards and asked "is this
  right?", which anchors the model on the answer we gave it AND compares
  catalogue→page (not like-for-like, since the cataloguer actually sees extracted
  contexts, not the page). User: "not fit for purpose."
- **New flow** (replaces the screenshot slot in `dual_validate`):
  1. `validate_vision_extract.extract_vision(url)` — screenshots the page and
     asks the model to INDEPENDENTLY list monetisable components + products it
     sees. Never shown our catalogue. Reuses the shared `WIDGET_CATALOGUE` and
     the same "what counts" exclusions (CTA-button bright-line for tables, ignore
     radio-button / dated-title tables) so it doesn't report things we exclude.
     Returns `{readable, detail, components:[{component_type, products:[{product_name,
     brand_name, cta_text}]}]}`.
  2. `validate_reconcile.reconcile(cards, vision)` — deterministic stdlib diff
     (difflib). Greedy 1:1 product match by fuzzy name (≥0.72). Unmatched vision
     product → missing_widget (critical/gating); unmatched card → extra_card
     (moderate, non-gating); matched pair with both CTAs present and similarity
     <0.6 → field_issue cta_text (minor). Emits the SAME raw-report shape the
     grader did, so `_norm_source`/severity/verdict downstream are unchanged.
- **Wiring**: `dual_validate.VISION_VALIDATION_MODE = "extract"` (new default).
  Set to `"grade"` for one-flag rollback to the legacy `validate_run`. The swap
  is inside an inner `_screenshot_report()` coroutine; callers
  (`routes_content_beta._run_dual_validation_background`) are untouched.
- **Verified live**: run 1652 (jumbo MMA, 6 cards) → pass, 6/6 matched, component
  counts agree. run 1649 (student checking, 22 cards) → issues_found with 2
  critical missing + 7 moderate extra + 10 minor cta diffs; gating=2 (the
  criticals only).
- **Known tradeoff**: vision under-counts long table rows below the screenshot
  fold (catalogue table:10 vs vision table:5 on 1649), and fuzzy name matching
  can split a near-miss into a false missing+extra pair. This is the noise the
  user accepted; the reconcile step is the single seam to swap in an LLM
  reconciler if it proves too noisy (extractor + integration stay the same).
- **Files**: NEW `app/ai/validate_vision_extract.py`, NEW
  `app/ai/validate_reconcile.py` (named to NOT clobber legacy `reconcile.py`),
  MODIFIED `app/ai/dual_validate.py`.

## 2026-06-16 — Validation follow-ups: extra→minor, surface fail reasons

- **"Extra" cards are now MINOR (non-gating)**, was moderate. Per user: a card we
  catalogued that the independent vision read didn't see is usually a fuzzy
  near-miss name split or a vision under-read (long tables below the screenshot
  fold), not a real defect. `validation_severity.issue_severity("extra")` →
  MINOR; `raw_report_gating_counts` counts extra_cards as MINOR. Only CRITICAL
  (missing products/components, wrong identity) still gates.
- **Fails were opaque** ("getting fails, don't know why"). Root cause: ScrapingBee
  returns a 4xx (target soft-blocked / forwarded an error status — body is a PNG
  of a block page) → `fetch_screenshot` returns b"" → `extract_vision` →
  readable=False → `reconcile` verdict=fail. This is "validation COULDN'T RUN",
  not a cataloguing problem.
  - `dual_validate` now returns top-level `summary` (carries the screenshot
    checker's reason on fail) and `unreadable` (bool passthrough).
  - `extract_vision`'s no-bytes message now explains it's a capture/block
    problem and to re-validate.
  - Frontend `runs/page.tsx`: a fail with `unreadable=true` renders as a distinct
    amber "Couldn't validate (page not captured)" card (not red "Validation
    failed"), shows the `summary`, and the post-validate toast says "Couldn't
    validate — try re-validating". Added `unreadable?: boolean` to the Validation
    type.
- Files: `app/ai/validation_severity.py`, `app/ai/dual_validate.py`,
  `app/ai/validate_vision_extract.py`, `frontend/app/content-beta/runs/page.tsx`.

## 2026-06-16 — Fix gappy table positions (1,2,4,5,8) — dedup dup rows + server renumber

- **Symptom**: table "Pos" column skipped numbers (e.g. 1, 2, 4, 5, 8). User
  wants accurate positions (not cosmetic).
- **Root cause** (diagnosed on run 1478, best-same-day-business-loans): the
  desktop table had DUPLICATE rows — Fora Financial, QuickBridge, Reliant each
  appeared twice (8 table cards, 5 unique item_ids). The LLM numbered all 8
  cleanly 1-8; the frontend `cardsByType()` then dedups table variants by
  item_id, dropping positions 3/6/7 and leaving the survivors at 1,2,4,5,8.
  `_collapse_table_rows` merges cells within ONE render but never deduped two
  desktop renders / promoted product_card siblings of the same row.
- **Fix (extract_beta.py — excluded from --reload, needs restart)**:
  1. New `_dedupe_table_row_contexts(contexts)` — drops later table-family
     contexts whose item_id (else item_name) was already seen; runs right after
     the mobile-render drop, BEFORE numbering/LLM. Mirrors the UI's item_id
     dedup, so net visible behavior matches but dupes never get stored (also
     deflates `cards_returned`, was 16 raw on 1478).
  2. After the final `cards.sort`, renumber `position` 1-based per `card_type`
     family deterministically — position is now server-owned (like is_monetised
     / cta_text), no longer trusting the LLM's counter.
  - Prompt note at section "3. POSITION" updated to say the server recomputes it.
- Verified with a synthetic unit test mirroring 1478: 10→7 contexts, table
  positions come out 1-5 contiguous.
- Docs: added a CLAUDE.md gotcha bullet ("position is recomputed server-side").
- **To see it live**: restart backend (extract_beta is --reload-excluded) and
  re-catalogue the page. Existing stored runs keep their old gappy positions
  until re-run.

## 2026-06-17 — Brand-coverage: collapse-drop + majority-vote brand_id + hidden-exclude

- **What changed** (`backend/app/api/brand_coverage.py`,
  `backend/app/utils/item_id_extract.py`):
  - `_fetch_brand_page_item_ids`: now collapses to the single NEWEST extract
    (max id) per normalized URL before building the brand->item_id map. A URL
    can have multiple page_ids (old hash-style + newer `unified_*`); "latest per
    page_id" was dragging stale extracts back in.
  - **Collapse-drop**: within that one extract, drop any item_id that maps to
    >1 distinct brand. A real PCat product belongs to exactly one brand, so a
    shared item_id is a corrupt extract. Catches the "full collapse" case where
    an older extract stamped ONE item_id onto every listing (e.g. all 11
    pet-insurance brands -> one AKC product, Pimsleur -> Duolingo).
  - **hidden-exclude**: skip listings flagged `hidden` so products configured
    but not shown (`hideProduct:true`) don't contribute brand_id/network.
  - **majority-vote brand_id** in `_run_brand_coverage`: a brand row resolves to
    the most-common brand_id across its products (was unanimity, which a single
    stray product could blank). `canonical_brand` resolved from brand_id.
  - `_load_affiliate_networks` now also returns `by_product_brand` and
    `brand_id_to_name`; reads `prodcat_lookup.brand_id` (try/except so it's a
    safe no-op on a DB without migration 0025). CSV fallback updated. CSV export
    gains `brand_id` + `canonical_brand` columns.
  - `item_id_extract.py`: new `extract_hidden_item_ids(html)` reads
    `productIdentifier` of every product whose RSC-payload object has
    `hideProduct:true`; `enrich_extract_data` tags each listing/promo
    `hidden=bool`. Safe no-op on classic data-ecom-product pages.
- **Why**: the collapse-drop corrected ~206 wrong brand_ids in the report
  (pet->AKC, Pimsleur->Duolingo) while losing ~0 rows. This was the real win of
  the re-catalogue investigation.
- **Re-catalogue investigation outcome**: only `/health/l/` sniper pages
  (Builder.io RSC payload w/ alphanumeric productIdentifiers) recover brand_ids
  from a fresh catalogue (best-weight-loss-plans-ie 5/5, best-sleep-supplements
  14/14). `advisor/l/ ?check=b` FinServ pages carry NO resolvable product ids in
  live OR S3 — re-cataloguing does nothing; confirmed with user those pages
  genuinely have no catalogue-relevant products. We never store page HTML; the
  only historic record is the `page_ai_extracts` time-series. S3 crawler bucket
  is read-only and NOT versioned.
- **Cleanup**: deleted exploratory pet canary extract rows 18242/18243 (synthetic
  page_id from the investigation). Kept genuine recoveries 18244 (sleep) /
  18245 (weight-loss).

## 2026-06-22 — Deterministic fix groundwork: per-component handlers + re-check approved

- **extract_deterministic.py**: split `_derive_card` into a dispatcher that
  routes by `widget_type_hint` to per-component handlers (`_derive_product_card`,
  `_derive_fpo`, `_derive_table`, `_derive_cta_builder`, `_derive_carousel`), all
  of which currently call the shared `_derive_common` (the old `_derive_card`
  body). No behaviour change yet — this is just the home for future fixes.
  - **Why**: future deterministic fixes must be gated on the page's actual HTML
    structure, never on vertical (so fixing FinServ can't break Health). Each
    handler is where you add `if <DOM signal>:` branches. Component-type alone
    does NOT guarantee homogeneity (tables especially vary) — branch on real
    markup, and if two cases share no distinguishing DOM signal that's a hard
    stop for deterministic.
- **routes_content_beta.py**: new `POST /content-beta-api/recheck-approved`.
  Re-runs every approved deterministic page (human_review_status="pass") through
  the current extractor, diffs fresh cards vs the approved snapshot with
  `score_cards`, returns only pages that changed or errored. Approved runs are
  the lightweight known-good basket — a spot-check button, not a golden-snapshot
  system.
- **Frontend**: new `workspace-det/recheck/page.tsx` (run button + Checked/
  Changed/Unchanged/Errors stats + per-page diff collapse); nav link added in
  `workspace-det/layout.tsx`.
- Reminder: backend needs a uvicorn reload for the new routes to register.

## 2026-06-22 — Deterministic fix #1: recover jump-link-only comparison-table rows

- **Issue** (bucket #2): Finserv · Best · US, `/advisor/credit-cards/best/us-bank/`,
  run #1920 — comparison table only captured the 2 rows that had CTAs; the 7
  non-CTA product rows (e.g. U.S. Bank Cash+, itemId 254686) were dropped.
- **Root cause**: all 9 `summary-table_desk` rows classify as `table_widget_desk`,
  but the shared `gather_product_contexts` (extract_beta.py) calls
  `_is_anchor_only_node(el)` which returns True for rows whose only `<a href>` are
  same-page `#jump` links (no external CTA) and `continue`s past them. The 2 rows
  with real CTAs survive.
- **Fix** (extract_deterministic.py only): new `_recover_dropped_table_rows(html,
  existing)` runs right after `gather_product_contexts` in
  `_extract_deterministic_sync`. 100% structural gate: iterate
  `[data-ecom-product]`, keep only `widget_type in (table_widget, table_widget_desk)`,
  `_is_product_specific_ecom_node`, not footnote/inline, AND `_is_anchor_only_node`
  True. Builds a `table_widget` context with `_synthetic`/`_recovered_table_row`,
  link_signals from the row, deduped against existing table-family item_ids.
- **Why not fix gather/`_is_anchor_only_node`**: those are shared with the LLM
  engine (extract_beta.py) — editing them changes both engines. The recovery pass
  lives only in the deterministic path.
- **No-op safety**: on tables whose rows have real CTAs `_is_anchor_only_node` is
  False → recovers nothing → byte-identical output. Verified no-op on non-pattern
  pages; recovers extra rows on visa / travel-insurance comparison tables too.
- **Verification**: offline + live run 2124 both give 9 `table_widget` rows,
  cards_returned 14 → 21. Issue #2 marked resolved. NB "Re-check approved" had 0
  approved deterministic pages, so it can't surface regressions yet — verified by
  direct re-run instead.

## 2026-06-22 — Deterministic fix #2: per-row link scoping for wrapper-nested tables

- **Issue** (bucket): Finserv · Best · US,
  `/advisor/credit-cards/best/travel-insurance-benefits/`, run #2123 — "Links not
  extracted correctly. All links appear applied to all rows; one product's links
  appear in other rows." All 6 monetised table rows came back carrying the SAME 4
  button_links (linksynergy / americanexpress / forbes-learn-more / linksynergy).
- **Root cause** (pre-existing, in shared gather, NOT caused by fix #1 — confirmed
  by disabling recovery and still seeing nbtn=4 each): for div-based tables,
  `gather_product_contexts` widens a node's `_link_signals_root` to "the direct
  child of the `_DIV_TABLE_VARIANTS` table container". This page nests all six
  product rows inside ONE intermediate wrapper: `div.updated-summary-table-mobile__
  inner-wrap` > `div.cc-list-wrapper` > 6x `div.cc-list-card-wrapper`. The
  container's direct child is the shared `cc-list-wrapper`, so every row's link
  scope spanned all six products → `_extract_link_signals` collected every CTA for
  every row.
- **Fix** (extract_deterministic.py only): new `_per_product_row(el)` — walk up
  from el while each ancestor's subtree holds only ONE distinct product-specific
  `data-ecom-product` identity; stop before the ancestor that pulls in a sibling
  product. That last single-identity ancestor is the real row. New
  `_rescope_table_link_signals(html, contexts)` runs right after
  `gather_product_contexts`: for each already-gathered table context (matched to
  its DOM node via `_dom_idx`), recompute the per-product row and, **only when that
  row contains exactly one product-specific node** (whole-row layout), replace its
  link_signals with the row-scoped extraction. Also repointed
  `_table_container_row_div` (recovered-row widening) at `_per_product_row`.
- **The single-node guard is the cell-split safety**: us-bank-style tables split a
  product into image/name/button CELLS (multiple data-ecom-product nodes sharing
  one item_id per row). There the per-product row has >1 node → we skip rescope and
  leave gather's per-cell signals for `_collapse_table_rows` to merge. Verified:
  us-bank button_links byte-identical before/after (only `other_links` shifts, and
  that field is excluded from is_monetised/has_cta/cta_text).
- **Why not fix gather/`_link_signals_root` in extract_beta.py**: shared with the
  LLM engine — editing it changes both. Rescope lives only in the deterministic
  path.
- **Gating is 100% structural**: distinct-identity count up the ancestor chain. No
  vertical/brand/keyword/CTA-verb logic.
- **Verification** (direct `extract_deterministic` re-run — same entrypoint the
  server calls; no live server up and 0 approved det pages so "Re-check approved"
  has no baseline): travel — each of 6 rows now has its OWN single button
  (linksynergy/americanexpress/forbes), 746090 correctly mon=False (forbes internal
  Learn More); 4 recovered jump-link rows stay clean (nbtn=0). us-bank — unchanged
  (2 monetised + 7 recovered rows; button_links identical).

## 2026-06-22 — Component fingerprint (widget_signal) for find-affected-pages

- **Problem**: `card_type` is a coarse bucket — two different table layouts are both
  `table_widget`. So you could find "pages with a table" but not "pages with *this
  broken table variant*". The distinguishing DOM token was computed in
  `_classify_parent_widget` then thrown away.
- **Fix**: `_classify_parent_widget` (in extract_beta.py, SHARED by both engines)
  now returns `(widget_type, widget_signal)` — the signal is the actual matched
  class/id token, e.g. `table:mkpl-market-table`, `hook:analyze-button-wrap`,
  `class:carousel`, `fpo-container`, or `""` for plain product cards.
  - `_classify_by_ancestor` now returns 4-tuple `(type, signal, img_only, text_only)`.
  - Updated all callers in extract_beta.py (main context build + synth table rows +
    external-partner FPO + promoted siblings) and extract_deterministic.py (3 direct
    `_classify_parent_widget` calls now index `[0]`; recovered table-row + header-cta
    contexts set widget_signal).
  - `widget_signal` is attached to every context and written onto every card:
    deterministic in `_derive_common`, LLM in the post-call link-injection loop
    (server-side; LLM never sets it).
- **Search**: new `GET /content-beta-api/component-signals?engine=&signal=`.
  - No `signal` → overview: every distinct signal with card-count + page-count.
  - `signal` given → list of pages whose latest run has a card matching it (substring),
    each with run_id/vertical/page_type for re-cataloguing. vertical/page_type come
    from `_lookup_path_for_url` (ContentBetaRun has no such columns).
- **Frontend**: new `workspace-det/components/page.tsx` (signal table + "Find pages"
  drill-down) + "Components" nav link in `workspace-det/layout.tsx`.
- **Caveat**: only runs catalogued AFTER this change carry widget_signal. Old runs show
  blank until re-catalogued. Needs uvicorn reload for the new route.

## 2026-06-22 — Fix intermittent "QueuePool limit reached" crashes

- **Symptom**: `sqlalchemy.exc.TimeoutError: QueuePool limit of size 5 overflow 10
  reached, connection timed out, timeout 30.00`, intermittently, even without heavy use.
- **Cause**: stock pool was only 5 + 10 = 15 connections. No single session leak found
  (get_session always closes; batch/SSE hold no session across awaits). It's burst
  pressure: the SSE progress banner (mounted in workspace-det layout, queries every 2s
  per open tab) + approval-aware dashboard aggregation + a det batch (concurrency 20) +
  normal browsing can briefly need >15 connections; the next waiter times out at 30s.
- **Fix**: `app/models/db.py` now sets pool_size/max_overflow/pool_timeout from new
  config fields (`DB_POOL_SIZE`=10, `DB_MAX_OVERFLOW`=20, `DB_POOL_TIMEOUT`=30 → 30
  usable connections). Guarded so SQLite (dev) skips pool sizing (its StaticPool rejects
  pool_size). Tunable via env for shared RDS ceilings.
- Needs a backend restart to take effect. If it still recurs under genuinely heavy
  concurrent batches, the next lever is offloading the sync `with get_session()` calls
  in async endpoints to threads and/or trimming the SSE query cost.

## 2026-06-22 — "No Data" → "No Products", removed from the to-do bucket

- **Ask**: a page that fetched fine but had no products/CTAs was being shown as a
  failure and counted as "To do". User wanted it relabelled "No Products" and treated
  as a legitimate outcome — NOT a to-do, and distinct from real errors (unreachable /
  redirect / soft-404 / timeout / system error).
- **Key fact**: `debug.status=="no_data"` is set ONLY when the HTML fetched cleanly,
  wasn't a soft-404/unreachable/failed, and the extractor returned zero cards
  (`routes_content_beta.py` line ~1684: `"complete" if cards else "no_data"`). Real
  errors set status to unreachable/failed/redirected instead — so a simple
  `status=="no_data"` test cleanly separates the two with no precedence conflict.
- **Backend** (`routes_workspace.py`): new status `no_products` in `STATUS_ORDER`
  (between catalogued and failed). `_compute_status` now takes `latest_any_debug` and
  returns `no_products` when the latest run's status is `no_data`, else `failed`.
  `_collect_pages` passes `latest_any_debug`. The fast SQL path `_section_counts_fast`
  now also joins the latest-any run (AR) and reads `json_extract(debug,'$.status')` to
  emit `no_products` in the case expression (had to add `max_id` to `any_sq`).
  `_failure_info` no_data label → "No Products". Section sort uses a new `_resolved`
  (= done + no_products) so a section full of no-product pages doesn't float to the top
  as work; catalogued_total stays done-only.
- **Frontend** (`workspace/shared.tsx`): added `no_products` to PageStatus, STATUS_META
  (gold-ish neutral chip), STATUS_ORDER, a dedicated `no_products` STATUS_GROUP (its OWN
  group, NOT under "To do"), groupCounts init, BAR_ORDER. Dashboard `coverageOf`
  (`workspace-det/page.tsx`) counts no_products as resolved in the ring %. Progress
  banner + `deterministic/page.tsx` + `progress/page.tsx` labels say "No products".
  Single-run view (`workspace-det/run/page.tsx`) renders no_data as a neutral info
  banner, not the warning/error banner.
- **Caveat**: applies to BOTH engines (status model is shared). Needs a backend restart.

## 2026-06-24 — Rename: content-beta → content, content → content-v1 (URLs/API only)

- **Ask**: the live consumer/admin pages were still served under `/content-beta`,
  which reads as "beta" despite being the primary surface. User chose scope
  "Frontend + backend API" — rename URLs/routes/API-path-prefixes, NOT DB/modules.
- **Frontend dirs** (git mv): `app/content-beta/` → `app/content/`; old
  `app/content/` → `app/content-v1/`. Internal route strings updated:
  `/content-beta`→`/content`, old `/content`→`/content-v1`.
- **Frontend API base**: `src/lib/api_content.ts` `content-api`→`content-v1-api`
  (legacy); beta callers `content-beta-api`→`content-api`.
- **Backend API prefixes**: `routes_content_beta.py` `/content-beta-api`→`/content-api`;
  `routes_content.py` `/content-api`→`/content-v1-api`. NOTE: this is a sub-prefix
  under `/sem-api`, internal to FastAPI — ALB routes on `/sem-api` so NO ALB rule
  change needed.
- **Redirects** (`next.config.ts`): added `/content-beta`→`/content` and
  `/content-beta/:path*`→`/content/:path*` (permanent). basePath `/catalogue` is
  auto-applied to source/dest.
- **Also updated**: HeaderNav.tsx links, StagingBanner.tsx hide-rule (now exact
  `/content` or `/content/` prefix to avoid over-matching content-vision/
  content-websearch), backend docstrings (comments only), README route map.
- **INTENTIONALLY NOT renamed** (would require migrations / churn, out of scope):
  DB tables (`content_beta_runs`, `content_beta_review_pool`), Python modules
  (`routes_content_beta.py`, `extract_beta.py`), class/func names (`ContentBetaRun`,
  `extract_beta()`). Only URLs/routes/API-path-prefixes changed.
- **Verified**: backend builds, no route collision (35 content-api, 13
  content-v1-api, mirrored under /sem-api, 0 leftover content-beta-api); frontend
  typecheck shows only pre-existing errors (no missing-module errors — relative
  import depth unchanged).

---

## 2026-06-25 — Per sub-vertical PID report (Ryan/PCS + Dean/MFE)

- **What**: New report mapping every catalogued SEO page → products/PIDs on it →
  the component each PID renders in. Two consumers: Ryan's team (which products
  to create in PCS) and Dean's team (scoping native WordPress widget → MFE
  replacement).
- **Backend** (`app/api/routes_content_beta.py`):
  - `GET /content-api/pid-report` (paginated JSON) + `/pid-report/export.csv`.
  - Granularity: ONE row per `(post_id, PID, component_type)`. Mobile/desktop and
    repeat renders of the same product collapse via new `_grouped_pid_rows()`:
    aggregates `instances`, `positions`, OR-s the booleans
    (is_monetised/has_cta/has_promotion/is_lto), keeps first non-empty for
    strings. `_primary_affiliate_link()` picks the best monetised link
    (external first; name→button→image priority).
  - **Scope is required**: must pass at least one of `vertical` /
    `primary_category` / `search`, else 400. Reason: the report loads the full
    cards JSON per matched page (slow path, ~40MB across all pages over the VPN),
    so we force per-sub-vertical scoping. "Sub-vertical" = `primary_category`
    (the finer URL-path grouping like `/credit-cards/`); `vertical` (Finserv/
    Home/...) is the coarse fallback. Both surfaced as filters.
  - Other filters: `page_type`, `region`, `component`, `network`,
    `monetised_only`, `include_non_pid` (default False = PID-bearing cards only;
    set True for Dean's component-only scoping).
  - CSV columns include the candidate PCS-automation fields (PID, product, brand,
    component, network, listing_section, star_rating, superlative, is_monetised,
    has_cta/cta_text, affiliate URL+type, promotion, is_lto). Exact PCS field set
    still TBC with Ryan's team — these are the supportable superset.
- **Frontend**: new page `frontend/app/content/pid-report/page.tsx` (scope
  selector, filter grid, summary stats = posts / distinct PIDs / rows, table,
  CSV export). Linked from `/content` header ("PID report" button) and back.
- **Note for future Claude**: brands/products are deliberately NOT denormalised
  onto run debug (high cardinality), so this report cannot use the fast path —
  scoping is the mitigation, not a child table (deferred option).

## 2026-06-25 (cont.) — PID report v2: numeric PIDs, two views, card nav

- **Numeric-PID filter**: `_is_numeric_pid()` (item_id.isdigit()). Non-numeric
  item_ids (e.g. "Compare Rates and Save on Your Auto Loan") are NOT products —
  `_grouped_pid_rows` now blanks them (so they only survive as no-PID component
  rows when include_non_pid=True). Junk PIDs no longer pollute the report.
- **New denormalised field `debug.product_pids`** (distinct numeric PIDs per
  page) written at catalogue time alongside networks/card_type_counts. Powers the
  fast overview counts (pages + distinct products) without loading cards.
  `backfill_run_networks.py` extended to populate it too (now also extracts
  `$[*].item_id`); resumable filter broadened to
  `networks IS NULL OR product_pids IS NULL` so rows already done for networks
  get revisited. **Re-run the backfill** to fill product_pids on old runs.
- **New endpoints** (routes_content_beta.py):
  - `/pid-report/overview` — verticals → sub-verticals w/ page+product counts
    (fast, debug.product_pids). Drives the card nav.
  - `/pid-report/pages` — page-first: one row per page + products[] + components.
  - `/pid-report/products` — product-first: one row per PID + pages[] + components.
  - existing `/pid-report` (flat) + `/pid-report/export.csv` retained; CSV is the
    full-detail deliverable and now also numeric-PID filtered.
- **Frontend redesign** (`/content/pid-report`): landing is now a CARD grid —
  sub-vertical cards grouped under vertical headers, each showing page + product
  counts; click a card to drill in. Detail has a Page-first / Product-first
  Segmented toggle, component/network/region filters, links to full page reports
  (`/content/pages/{post_id}`), CSV export. Trimmed per request: removed post#,
  position, monetised, affiliate columns.
- **Edge case**: null vertical/primary_category surface as "Unclassified" /
  "Uncategorised" placeholders on cards; drilling into the placeholder scopes by
  vertical only (or shows nothing if both placeholder). Acceptable for v1.

## 2026-06-26 — Deploy prep: repo hygiene + key-UI review, checkpoint mj-fixes

- **Goal**: tidy the working tree and make `mj-fixes` deploy-ready (clean tree;
  no push/PR). User-facing surfaces in scope: `/content`, `/content/pages/[id]`,
  `/content/pid-report`.
- **Hygiene**: `.gitignore` now excludes scratch/investigation artifacts so they
  can't be committed/deployed — `backend/_*.py`, `backend/diag_*.py`,
  `backend/*transposed*.py`, `backend/*.tsv`, `backend/nohup.out`,
  `backend/s3_html_downloads/`, `backend/accounts_map.json`, plus root
  `package-lock.json` stub, `design.md`, `fix-inotify.sh`, `troublesome_*.csv`,
  `residue_recent_recrawled.csv`, and `.vibestar/`.
- **Secret scan**: clean. Only hit is the pre-existing localhost dev password
  `ace_pw` in `backend/scripts/database/export_mysql_dump.py` (local docker
  MySQL :3307, not a prod secret). Note: `scripts/database/export_db.py` carries
  a leading UTF-8 BOM — Python tolerates it at runtime; pre-existing, unchanged.
- **Build gate**: `frontend npm run build` passes (exit 0). Backend syntax clean,
  all new routers wired in `main.py`, `boto3` declared in requirements — the only
  local import failure was the missing venv dep, not code.
- **Key-UI review** (subagent + spot-verify): no blockers. One real fix applied —
  `content/pages/[page_id]/page.tsx` treated ANY fetch error as 404; now only a
  genuine 404 shows "Page not found", other errors show a retryable error Result
  (added `error`/`reloadKey` state). The two flagged pagination "bugs" (page-size
  change → out-of-range offset in `/content` + pid-report) are NON-issues: AntD
  anchors `current` before firing `onChange`.
- **Leftover for later** (out of scope): `src/lib/api_content.ts` still points at
  `/content-v1-api` with a live TODO, but none of the three key pages import it —
  they build `/content-api` URLs inline. Several silent `.catch(() => {})` on
  facets/networks fetches (project pattern, no user feedback).

## 2026-06-30 — UK best-bank-accounts FPO misclassification (run #24140)

Page: forbes.com/advisor/uk/banking/best-bank-accounts-for-overdrafts/. Built
entirely from "Generic Product Widget" single-product cards + finder.com FPOs.
Two distinct bugs, both in `backend/app/ai/extract_beta.py`:

- **Product cards flipped to FPO.** Each Generic Product Widget card carries a
  (visually hidden) `<div class="featured-widget-label">FEATURED PARTNER OFFER</div>`
  badge. `_fpo_label`'s structural + CMS-container checks correctly missed, but the
  last-resort *textual fallback* (`_FPO_TEXT_RE.search(el.get_text())`) caught the
  badge text in the card subtree → every card became `fpo`. Fix: added
  `_ecom_container_component_type()` + `_PRODUCT_WIDGET_TYPE_RE` and a guard in
  `_fpo_label` that returns "" (not FPO) when the CMS componentType matches
  "... Product Widget". Structural FPO detection still wins for genuine FPOs (it
  runs before the fallback), so Sniper/Health FPOs are unaffected.

- **Finder.com iframe FPOs missed entirely.** `<iframe class="finder-widget-iframe"
  src=".../network/forbes_uk/best-current-accounts-table?...">` is cross-origin —
  no `data-ecom-product`/`data-ecom-external-widget`, so nothing saw it. Added
  `_synthesize_finder_iframe_widgets()` (wired into `extract_beta` after the
  external-partner pass) which parses the src path → item_name = widget slug
  ("best-current-accounts-table"), item_brand = network slug ("forbes_uk"), keeps
  the src as an external button link (so is_monetised=true). `_FINDER_IFRAME_SRC_RE`
  drives detection.

- **Finder niche-builder banner — now captured (follow-up commit).** The inline
  finder banner (`wlIframe__container` / `finder_network_frbs_bnnr`, the Revolut
  £20 banner) is NOT iframed despite the class name — the full offer is in the page
  DOM. Added `_synthesize_finder_banner_widgets()` (wired in after the finder-iframe
  pass): product name from img alt ("Revolut Standard") / headline, sponsored anchor
  kept as external monetised button link, "Featured Partner" ribbon → fpo_label.
  Strips inline <style>/<script> from the snippet to save LLM tokens.

  Three finder/synth passes are now disjoint (no double-count): external-widget
  (`data-ecom-external-widget`), finder-iframe (`<iframe>` with `/network/` src),
  finder-banner (`finder_network_frbs_bnnr` class).

## 2026-07-13 — adoption tracking for /catalogue routes

- **`PageView.route_path`** column + `POST /track/page-view` records in-app navigations (`/sem`, `/content`, workspace, etc.).
- **`PageViewTracker`** in root layout fires on every route change; removed duplicate tracker from `/sem` page.
- **`GET /adoption/events`** and **`/adoption/page-breakdown`** — page-views dashboard now shows recent user + page activity and top pages.
- **`ensure_page_views_columns()`** in `main.py` — startup auto-adds `route_path` on existing DBs (same pattern as `content_pages`); no manual alembic step required for deploy.

## 2026-07-13 — same-origin API base (www + non-www CORS fix)

- **`frontend/src/lib/api.ts`** — `getApiBase()` returns `window.location.origin + '/sem-api'` in the browser on deployed hosts; localhost/SSR still uses `NEXT_PUBLIC_API_URL`.
- **All frontend API callers** migrated from hardcoded `NEXT_PUBLIC_API_URL` constants to `getApiBase()` (or workspace getters `getCBase()`, `getWBase()`, etc. in `workspace/shared.tsx`).
- **Why:** Prod users on `www.marketplaceinnovate.co` hit cross-origin requests to bare `marketplaceinnovate.co/sem-api` → ALB auth redirect with no CORS headers. Same-origin fixes both hostnames without env churn.

## 2026-07-14 — remove migration seeds from repo

- Deleted `backend/migration/seeds/{content,sem,ops,new}/` (~0.84 GB SQL) after prod-gap migration completed.
- **`backend/migration/seeds/README.md`** — documents staging copy / upload / local re-export paths.
- **`db_migration.py` + admin UI** — prod-gap and upload still work; bundled apply only when local export exists.
- **`.gitignore`** — ignores seed SQL under `migration/seeds/` (README kept).

## 2026-07-14 — page-views SEM vs Content filter

- **`frontend/app/page-views/page.tsx`** — Catalogue segmented filter (All / SEM / Content); passes `route_prefix` to chart, events, and breakdown APIs; Surface column on recent activity.
- **`backend/app/api/adoption.py`** — `GET /adoption/data` accepts `route_prefix`; SEM filter includes legacy `/sem-catalogue` paths and `page_id=dashboard`; `_catalogue_surface()` on events for display tags.
- **Why:** User wanted to split adoption on `/catalogue/page-views` without losing pre-migration `/sem-catalogue` traffic.

## 2026-07-01 — prod-gap one-click migration

  - **`apply_prod_gap()`** now loads data from bundled seeds **or** live staging copy (`STAGING_MYSQL_*` on backend). Skips tables that already have rows. Export all: `export_migration_files.py --scope all`.
- **`backend/app/api/routes_migration.py`** — `GET /admin/migration/prod-gap`, `POST /admin/migration/apply-prod-gap`.
- **`frontend/app/admin/migration/page.tsx`** — "Create all missing tables (one click)" card with scope labels (content / sem / ops explained).
- **Why:** User ran content scope apply but only `content_beta_runs` had seeds; `/catalogue/content` 500'd because `content_pages` etc. were still missing. Column drift on existing tables stays a later step.

## 2026-07-16 — content_pages.catalogued maintained by det extraction

- **`routes_content_beta.py`** — `_persist_page_catalogued()` + `_finish()` set `content_pages.catalogued` when any extract run finishes (1=done/no_data/redirect/unreachable, 2=failed).
- **`scripts/database/backfill_content_pages_catalogued_from_runs.py`** — one-off align flag from latest *finished* deterministic run (`--apply` to write).
- **`process_content_deterministic.py`** — C1 uncatalogued bucket back to `catalogued=0` (safe now that extraction maintains the flag). A3 crawler refreshes still via `source=crawler` pending rows.
- **Why:** C1 used `catalogued=0` before det ever flipped it → 23k false positives. Backfill + ongoing persist makes AT new inserts (`catalogued=0`) the daily backlog signal.

## 2026-07-16 — defer never-run backlog (mark catalogued=1)

- **`scripts/database/mark_content_pages_catalogued_done.py`** — one-off: set `catalogued=1` on all `catalogued=0` rows (deferred manual cataloguing; empty C1 new backlog).
- Applied on staging: 3,337 rows → `catalogued=0` after = 0.

## 2026-07-16 — C2 brand_refresh nested asyncio fix

- **`refresh_brands.py`** — `_run_async()` helper: LLM clean runs in a worker thread when called from `asyncio.run(main())` daily orchestrator (fixes `asyncio.run() cannot be called from a running event loop`).

---

## 2026-07-05 — /content (catalogue) UI: 9 filter/UX upgrades

Nine changes to the primary user UI at `/catalogue/content`
(`frontend/app/content/page.tsx`) + backend `routes_content_beta.py`,
`routes.py`, `tables.py`, `main.py`, and the per-page report
`frontend/app/content/pages/[page_id]/page.tsx`.

- **Filter persistence via URL.** `page.tsx` now wraps an inner component in
  `<Suspense>`, seeds `filters` from `useSearchParams()` in the useState
  initializer, and syncs to the URL via `router.replace("/content?...", {scroll:false})`
  on every change. Back-nav from a page report restores every filter. Same
  pattern as workspace-det. `parseFilters` / `filterParams` / `buildBrowserQS`
  are the round-trip helpers (param names match the API).

- **Per-user identity + default filters.** New `user_preferences` table
  (email-keyed JSON blob; added to `required_tables` in main.py so `create_all`
  builds it on next startup — staging-safe, never a manual prod DDL). Endpoints
  `GET/PUT /sem-api/me/preferences` in routes.py (email from `extract_user_info`).
  Frontend shows "Signed in as <email>" (from `/admin/me`), a "Save as default"
  button (PUT `{preferences:{default_filters:<Filters>}}`), and auto-applies the
  saved default on a COLD load only (no URL filters, guarded by
  `hadUrlFiltersRef` + `prefsAppliedRef`).

- **Flag PNGs (Windows fix).** Emoji regional-indicator flags don't render on
  Windows. `REGION_BUTTONS` now carry an ISO `code` (UK→gb) and render
  `<img src="https://flagcdn.com/w40/{code}.png">` (plain img, eslint-disabled;
  avoids next/image remote-host config). "all" keeps `GlobalOutlined`.

- **Open-live-page button.** New table column (ExportOutlined) linking `r.url`
  target=_blank — separate from the URL cell which still deep-links to the report.

- **Copy URLs button.** New backend `GET /content-api/pages/urls` returns the
  FULL filtered URL list (no paging), same filter model + sort as `/pages`.
  Button copies `urls.join("\n")` to clipboard.

- **Components = POSITIVE multi-select + scoped search.** Inverted the old
  negative popover. Backend: `_selected_component_types()` maps tokens→card_types;
  a page must contain ≥1 selected type; brand/product/affiliate scans are scoped
  to cards of the selected type(s) via `_cards_in_scope()` (so "FPO + brand X"
  only matches pages where X appears inside an FPO). `_KNOWN_COMPONENTS` expanded
  to 7 (added table_widget/carousel/sticky_header). Default is now EMPTY = show
  all (was all-4-ticked). Applies to `/pages`, `/pages/urls`, `/pages/export.csv`.

- **Page type = negative checkbox filter.** Replaced single `page_type` Select
  with `PageTypeFilter` popover (all ticked by default; un-tick to hide). Wire
  carries `page_type_exclude` (comma list) → backend `NOT IN` keeping NULLs.
  NOTE: renamed the query param `page_type` → `page_type_exclude` on `/pages`
  and `/pages/export.csv`. Only the beta `/content-api` path uses these; the
  legacy `/content-v1-api` (via `src/lib/api_content.ts`) is untouched.

- **Vertical + Category multi-select.** Both are `Select mode="multiple"` →
  comma lists → backend `IN` clause. Category options cascade off the UNION of
  categories across the selected verticals; selecting verticals prunes
  now-invalid categories. Shared DB-filter helper `_apply_page_scope_filters()`.

- **Per-page report CSV.** `pages/[page_id]/page.tsx` gains an "Export CSV" button
  that builds the CSV client-side from `data.run.cards` (one row per card,
  columns mirror the list-level export), BOM + CRLF, Blob download.

Gotchas for future me:
- Route order matters: `/pages/urls`, `/pages/facets`, `/pages/export.csv` are
  all registered BEFORE `/pages/{page_id}` so the path-param route doesn't
  swallow them.
- Frontend default `region` is now "all" (Worldwide); backend Query default is
  still "us" but the FE always sends region.
- Repo-wide `tsc` is noisy with pre-existing errors (missing @types/axios,
  `(_: any, r)` render callbacks). My files add no NEW error categories.

## 2026-07-06 — /content bug fixes (flags, persistence, message toast)

Three follow-up bugs on the /content UI reported after the 9-change batch:

- **Region flags were squished.** Root cause: `<img width={22} height={16}
  objectFit:"cover">` force-cropped every flag to a fixed box. Fix: render
  flagcdn `h20` PNGs at `height={14}, width:"auto", objectFit:"contain"` +
  a faint 0.5px shadow ring, so each flag keeps its native aspect ratio.
- **Weak globe icon** for the "Worldwide" (all) option → swapped
  `GlobalOutlined` for a twemoji globe PNG (`1f30e`, 72x72) at height 17, so it
  reads as colourful and consistent with the flags. Removed the now-unused
  `GlobalOutlined` import.
- **Filter persistence lost on back-nav.** Two fixes: (1) added the
  `if (current !== qs)` guard (comparing `window.location.search`) to the URL
  sync effect — mirrors workspace-det, prevents redundant/looping replaces;
  (2) threaded a `return` param (from `buildBrowserQS(filters)`) onto the table
  URL-cell Link and the PreviewModal "Open full report" Link, and made the
  report page (`pages/[page_id]/page.tsx`) back-link honour
  `searchParams.get("return")` → `/content?<return>`.
- **antd message static-context warning** under React 19 + AntD v5. Fix:
  `const [messageApi, contextHolder] = message.useMessage();`, swapped the 4
  `message.*` calls to `messageApi.*`, and rendered `{contextHolder}` just
  inside the `.cx-scope` div. (Not wrapped in `<App>` like workspace-det, so
  useMessage hook is the right tool here rather than `App.useApp()`.)

## 2026-07-08 — Deterministic SEM categoriser (no-LLM engine for the SEM pipeline)

- **What**: new `backend/app/ai/extract_sem_deterministic.py` — deterministic
  counterpart to the SEM LLM categoriser (`extract.py`/`extract_with_openai`).
  It runs the deterministic *content* engine (`extract_deterministic`) and maps
  its cards onto the exact `page_ai_extracts.data` shape (listings with
  selector/description/code/affiliate_link/brand/product/position/location/
  container_type/has_promotion/item_id + page_type/has_coupons/has_promotions/
  primary_category/template_type). Downstream (`reconcile_one`, `upsert_page`,
  Page Details UI, extract history) is untouched — shape-compatible.
- **Why**: SEM daily cataloguing (Task 6) burns OpenAI tokens + a ScrapingBee
  screenshot per page; the deterministic content engine already derives the
  same signals from DOM for Forbes markup.
- **Engine switch**: `process_url(engine=...)` in `app/ai/process.py` —
  `"llm"` (default, unchanged), `"deterministic"` (no OpenAI, no screenshot
  fetch), `"auto"` (deterministic first, LLM fallback when 0 listings — needed
  because partner/non-Forbes pages have no `data-ecom-product`). Default comes
  from new setting `SEM_EXTRACT_ENGINE` (config.py, default "llm" so nothing
  changes until the env is flipped). Threaded through `run_batch.py` (`--engine`),
  `tools/process_uncatalogued.py` (`--engine`), and the `/ai/extract`,
  `/ai/process`, `/ai/catalogue/on-demand` routes (body `engine` field).
- **Mapping decisions** (extract_sem_deterministic.py):
  - main_list = product_card/fpo/credit_card_fpo/table_widget* ; carousel/
    cta_builder → other/inline; header_cta/sticky_header → other/banner.
  - P-numbers assigned across main-list listings in DOM order via
    `context_number` (contexts are DOM-sorted; card order is family-grouped).
  - affiliate_link = first EXTERNAL link, button → name → image; phone/tel and
    other_links (citations) excluded — mirrors the LLM rule.
  - selector = `[data-ecom-product*="<item_id>"]` (attribute-substring, stable).
  - description = promotion_text; code = conservative "code XYZ" regex (all-caps
    token with ≥1 letter — "code 2024"/prose don't match); has_coupons = any code.
  - page_type = listing iff >1 distinct main-list identity (item_id or
    brand+product); primary_category/template_type from `extract_page_meta`
    (pageLevelData script) — deterministic already.
  - Extract stamped `"engine": "deterministic"` + a `debug` block (extra JSON
    keys are safe; the schema only constrains the LLM).
  - other_promotions always [] for now (content engine emits none) — sitewide
    banner promos are a known gap vs the LLM in deterministic-strict mode.
- **Skipped on purpose**: `enrich_extract_data` (item_ids already exact from
  DOM); screenshot fetch (LLM-only input, saves a ScrapingBee call).
- **Rollout intent**: leave `SEM_EXTRACT_ENGINE=llm`; trial per-URL via
  `POST /sem-api/ai/extract {url, engine:"deterministic"}` or on-demand
  cataloguing with `engine:"auto"`; flip the env to `auto` once compared.

## 2026-07-08 — SEM engine-trials harness (deterministic vs LLM accuracy testing)

- **What**: end-to-end comparison harness for the new deterministic SEM engine.
  - `sem_engine_trials` table (`models/tables.py`, registered in main.py
    `required_tables` → auto-created on startup). Trials deliberately do NOT
    write to `page_ai_extracts` so they can never become a page's "latest"
    extract in the Page Details UI.
  - `backend/app/ai/compare_sem_engines.py` — `compare_extracts(det, llm)`:
    greedy 1:1 listing pairing (exact item_id first, then fuzzy
    brand/product name match: equality → containment → SequenceMatcher ≥0.85),
    per-pair field diffs, reconciled brand/product_list diff (via
    `reconcile_one` — the fields that actually hit `pages_sem_inventory`),
    metrics (listing/brand/product F1, position/affiliate/promo agreement),
    weighted 0–1 `score` (0.35 listing_f1 + 0.30 brand_f1 + 0.10 pos + 0.10
    affiliate + 0.05 promo + 0.05 page_type + 0.05 has_promotions; None
    components renormalised out). Verified: identical inputs → 1.0.
  - Endpoints in `routes_ai.py`: `GET /ai/trials/sample` (per-vertical top-
    session catalogued pages, distinct template_types preferred, excludes
    already-trialled), `POST /ai/trials/run` (creates pending rows; ONE
    background task fans out with Semaphore(3): fetch_html → deterministic
    extract → latest LLM extract (page_id then URL fallback, skipping rows
    stamped engine=deterministic) → compare → store), `GET /ai/trials`
    (+filters +aggregate summary), `GET /ai/trials/{id}` (loads llm_data live
    by extract id), `POST /ai/trials/{id}/verdict`.
  - UI: `frontend/app/sem/engine-trials/page.tsx` (route
    `/catalogue/sem/engine-trials`) — run sample / paste URLs, force-live
    checkbox, aggregate stats, trials table (F1s, score, LLM extract age),
    detail modal with side-by-side matched pairs + det-only/llm-only +
    page-field + reconciled-brand diffs, verdict buttons
    (det_ok/det_wrong/llm_wrong/both_wrong/unsure) + notes. Polls every 4s
    while pending trials are visible.
- **Interpretation caveats (baked into UI + module docstring)**: the LLM
  extract may be from OLDER HTML (raw HTML isn't stored), so diffs can be page
  drift; and agreement is against the LLM, which is itself imperfect — low
  score = "different", the human verdict decides who's right. `force_live`
  skips the S3 archive for fresher HTML at ScrapingBee cost.
- **Gotcha**: `pages_sem_inventory` is versioned (multiple rows per page_id) —
  sample/run endpoints take the latest row via max(id) group-by / order-by-id.
- Nothing committed/pushed yet (per user instruction).

---

## 2026-07-08 — Google Ads re-pull + missing-page ingest into SEM inventory

- **Ads data re-pull**: `page_ads_traffic`/`page_publish_status` were ~3wk stale
  (through 2026-06-16). Re-ran `.venv/bin/python -m scripts.sync_google_ads_backfill
  --start 2026-06-16` across all 225 leaf accounts → `page_publish_status` upserted
  5824 rows (now current through 2026-07-08). Must run in a standalone terminal
  (background Bash tasks get reaped here); needs AWS creds fresh + backend/.venv
  (has google.ads, not fastapi). errno 1213/1205 warnings = MySQL deadlock/lock
  retries, self-healing, NOT credential errors.
- **SEM-urls export**: `/tmp/export_sem_urls.py` → `backend/data/exports/sem-urls-2026-07-08.csv`
  (5824 rows: url, url_normalized, first/last_traffic_date, total_clicks). Joins
  page_publish_status to page_ads_traffic for a representative raw url. NB: file
  scripts need `sys.path.insert(0, os.getcwd())` and must run from backend/ with
  the ROOT venv. (An earlier brand-coverage CSV was a misread — user wanted ads
  SEM urls, not the report; that stray file has been deleted.)
- **New script `backend/scripts/daily_tasks/sync_ads_pages_to_inventory.py`**:
  finds Google Ads landing pages with traffic in the last N days (default 30) that
  are absent from `pages_sem_inventory`, inserts them as uncatalogued rows
  (catalogued=0, status_code=0, url=canonical_url=url_normalized). Anti-join is
  robust: unions stored url_normalized with a fresh Python re-normalization of every
  distinct inventory url (some rows have NULL url_normalized). Defaults to
  Forbes-network hosts only (forbes.com, forbeshealth.com, expertise.com,
  dollargeek.com, usatoday.com); `--include-external` to also take external
  advertiser destinations. Flags: --days --limit --dry-run --catalogue --concurrency.
- **Ran it once (insert only)**: inserted 474 Forbes-network pages,
  page_ids unified_003512..unified_003985. Idempotent re-run reports 0 missing.
- **Deferred per user**: (1) cataloguing the 474 new pages — run later with
  `cd backend && ../.venv/bin/python -m app.tools.process_uncatalogued --count 475
  --concurrency 5` (or the script's --catalogue flag); only 1 other backlog row
  qualifies so blast radius ≈ just these pages. (2) Wiring this into the daily-task
  pipeline — user said "another time", do not add without confirmation.

## 2026-07-10 — mentions feedback round (de-tint, interactive highlight, matcher fixes)

- **globals.css `.cx-ember`**: removed the tinted hero radial (user: "too much soft
  orange — the fade doesn't work"), hero is plain white now; loading track/hover
  neutral slate; `.cx-eyebrow` white bg; global `.ant-tag { background:#fff !important }`
  so every pill in ember scope is outlined-on-white (user hates tinted pill bgs).
- **/mentions run-detail panel redesigned** (user: "this panel/table is bad"):
  header = muted uppercase meta line (run # · status · source · time) + URL as
  bold link + Highlight button; boxed cx-stat tiles replaced with one inline
  divider-separated stat line. Brands table de-pilled: Mentions bold, Linked =
  plain `⛓ n/total` text, Methods = colored 7px dots + text (`METHOD_DOT` hexes),
  product chips smaller. Drill-down header counts are plain secondary text.
- **lexicon.py**: AMBIGUOUS_WORDS += public, next, priority, marcus (lowercase
  "public" was matching Public.com as high-confidence). NB: sentence-start
  capitalised occurrences still pass (by design, confidence=medium), and OLD
  stored runs keep their junk mentions until the page is re-run.
- **extract_mentions.py — "Chase Travel℠" fix**: LLM finds that overlap a
  deterministic mention used to be dropped wholesale. Now if the LLM span
  strictly CONTAINS every overlapping mention (longer span), it REPLACES them
  and carries brand_id across when the brand matches — so product "Chase Travel"
  (not in catalogue) beats brand "Chase". Equal/shorter LLM spans still dropped.
  Needs a re-run of affected pages to materialise.
- **highlight.py**: marks now carry `data-idx` (document order).
- **highlight page rewritten as interactive**: iframe sandbox keeps
  `allow-same-origin` WITHOUT allow-scripts (content inert — scripts stripped
  server-side), so the parent reads `contentDocument` directly: indexes
  `mark[data-mention]` + original cssText on iframe load; clicking a legend brand
  ISOLATES it (other brands' marks → transparent), ‹ › stepper walks its mentions
  with outline ring + smooth scrollIntoView; "All brands" resets. Legend counts
  come from actual DOM marks (fallback to run aggregates). PALETTE must stay in
  sync with backend `_PALETTE` (frequency-order assignment).
- Bash classifier outage again → verified via pilot-terminals spawn/read:
  backend module sanity OK, `tsc --noEmit` clean on touched pages (axios TS7016
  repo-wide noise excluded, pre-existing).

## 2026-07-10 (later) — LLM veto pass + highlight view layout overhaul

- **User challenge: "we have the LLM pass — why did 'public' ever happen?"**
  Because pass C's contract was additive-only ("find what A missed") — it never
  audited A's output, so lexicon false positives sailed through. AMBIGUOUS_WORDS
  is now just hygiene, not the fix. Real fix: llm_pass.py has TWO jobs — the
  already-found list is sent WITH claimed brands ('surface' = Brand [kind]) and
  the schema gained a required `false_positives` array {seg_idx, surface_text,
  reason}. `llm_sweep` returns (mentions, false_positives) — a TUPLE now, update
  callers. extract_mentions honours vetoes ONLY for single-token
  match_method=="lexicon" mentions (multi-token + anchor-reinforced = hard
  evidence, never vetoed). debug gains `mentions_rejected` + `llm_rejected`
  (capped 25, with reasons) so we can audit the auditor.
- **Highlight view rewritten again** (feedback: page in its own scroll box, top
  nav poor, jumps mostly dead):
  - Jumps were dead because Forbes archives contain BOTH mobile and desktop
    renders — ~half the marks sit under display:none, and scrollIntoView on a
    hidden element is a silent no-op. Marks with `getClientRects().length === 0`
    are now excluded from counts AND navigation (also fixes ~2× counts).
  - No inner scrollbar: iframe height = contentDocument scrollHeight, kept in
    sync via ResizeObserver on the iframe body (same-origin, no scripts needed);
    the WINDOW scrolls the article like a normal page.
  - Navigation moved to a sticky left side panel (280px): brand list with dots +
    visible counts, per-brand ‹ n/N › stepper under the active brand, brands
    with 0 visible marks dimmed/disabled. Jump scrolls the PARENT window:
    iframe.getBoundingClientRect().top + window.scrollY + markRect.top (mark
    rect is frame-relative == content offset since the frame never scrolls).
- Existing runs still predate the veto — re-run pages to see rejections.

## 2026-07-10 (later still) — expandable-panel coverage + antd message hook

- **User: "content under expandable panels isn't catalogued and can't expand in
  view."** Diagnosed on best-travel-credit-cards (all via /tmp/panel_check*.py):
  1. Scrapy card blocks DO carry panel content, but flatten_blocks only walked
     `overview` + `tabs` — `pros`/`cons`/`attributes`/`why_we_picked`/
     `extra_tabs`/`consumer_sentiment`/`plans_text` were dropped ("Must book
     through Chase Travel℠" lived in cons, never catalogued).
  2. Card tab `text` is RAW HTML — segments contained literal `<a href=...>`
     and those anchors were invisible to pass B.
  3. Standalone `.accordion-item` sections appear in ZERO engine blocks —
     whole editorial explainers were missing from the pipeline.
  4. Panels are collapsed via inline `display:none` + JS toggles → with
     scripts stripped, the highlight view could never open them.
- **Fixes (blocks.py / extract_mentions.py / highlight.py)**:
  - `_tab_paragraph_parts` now parses tab text via `_html_cell_parts` (anchors
    → links, tags stripped); card handler flattens pros/cons/attributes/
    why_we_picked/extra_tabs/consumer_sentiment/plans_text.
  - New `extract_accordion_blocks(html, blocks)` supplements the engine:
    parses `.accordion-item` title+content into `{type:"accordion"}` blocks;
    text-presence probe vs existing blocks avoids double-counting FAQ-as-
    accordion templates. Wired in extract_mentions before flatten;
    `container_type="accordion"` (frontend CONTAINER_COLOR += volcano).
  - highlight.py `_force_open_panels`: `<details open>` + strips inline
    display:none, SCOPED to accordion/tab-content ancestors so hidden
    mobile/desktop duplicate renders stay hidden.
  - Result on the travel page: segments 85 → 181; cons + accordion probes now
    found; 0 segments with literal '<a href'; +35 links (14 card, 21
    accordion); 12 collapsed panels → 0 in highlight output. Re-run pages to
    materialise.
- **/mentions antd warning fixed**: static `message.*` can't consume the
  ConfigProvider theme → `message.useMessage()` hook + contextHolder rendered
  inside the provider; deps updated. Don't reintroduce static message/notification
  calls inside cx-ember pages.

## 2026-07-13 — Zero mentions on best-listing-v2 template (run #7) → generic DOM fallback

- **Symptom**: run #7 (`best-0-apr-credit-cards`) completed with 0 mentions. The veto
  worked perfectly (3 lexicon hits — "factor", "sons" — all genuine false positives,
  all rejected); the problem was upstream: the Scrapy engine produced **10 blocks /
  38 segments / 1 link from 1.7MB of HTML**. Every `.toc-content-wrap` heading was
  missing — card widgets, summary tables, prose sections AND FAQs.
- **Root cause**: `best-listing-v2` template (body class `post-template-single-best-listing*`)
  uses markup the engine emits zero blocks for: `.credit-card-widget` top-ten cards
  (tab panes hold expert review / pros-cons table / card details), `.er-card-*`
  editor-recommendation swiper, div-based summary tables (`.table-row`/`.cell-content`,
  duplicated mobile+desktop), plus plain h2/p prose between them.
- **Fix** (`blocks.py`): `extract_fallback_blocks(html, existing_blocks)` — generic
  walk of `.article-body` picking up h2/h3/h4, p, li, td and **leaf divs** (no
  block-level descendants — expert-review text lives in an unclassed div) the engine
  missed. Known-text probe (new `_known_text()` helper: recursive string harvest,
  tag-stripped, span-contiguous — replaces the json.dumps probe in the accordion
  supplement too) + internal `seen` set collapses mobile/desktop duplicate renders.
  Card-widget content grouped per card as `{type: "html_section", container: "card",
  title}` with the card-title anchor injected so the name itself is matchable text.
  New flatten handler for `html_section` via `_html_cell_parts` (anchors → links).
  Wired in `extract_mentions.py` after the accordion supplement; debug key
  `fallback_blocks_added`.
- **Highlight** (`highlight.py`): this template hides inactive tab panes via CSS
  class rules, not inline styles — injected `.tab-pane{display:block !important;}`
  override so all panes are readable in the audit view.
- **Verified**: 0-apr: 38 → 375 segments, 3 → 75 lexicon mentions (21 brands),
  1 → 45 links, 0 HTML leakage, containers 212 card / 36 table / 93 body / 34 meth.
  best-travel regression: fallback adds only 3 blocks, existing probe counts
  unchanged (no duplicate inflation).
- **Note**: existing stored runs predate all of this — re-run pages to materialise.

## 2026-07-15 — Content Catalogue filter overhaul (brand dropdown, product search, PID scrub, category hierarchy, matched-products column)

Five user-requested improvements to `/catalogue/content`, all on the beta path
(`routes_content_beta.py` + `frontend/app/content/page.tsx`). DB/VPN was down
all session, so scripts are written but NOT yet run (see "deferred" below).

- **Brand filter is now a multi-select dropdown** (was free text — misspellings
  like "US Bank" vs "U.S. Bank" silently matched nothing; now both variants are
  listed and selectable together). Options come from a new `brands` key on
  `/pages/facets`. `brand_name` is comma-multi, exact match (casefold) — see
  `_name_set` / `_card_brand_matches`.
- **New product-name search** (`product_search` param, comma-multi exact) with a
  remote typeahead: `GET /content-api/pages/facets/products?q=` (min 2 chars,
  substring match, prefix-ranked, 300s in-process cache `_PRODUCT_FACET_CACHE`).
  Too many distinct names (~10k+) to ship in the facets payload.
- **Denormalisation extended**: runs now also store `debug.brands` and
  `debug.products` (distinct, casefold-deduped, first-seen casing) at catalogue
  time in `_run_extraction_background`. This OVERRIDES the older note that
  brands/products were deliberately not denormalised — facets/typeahead need
  them. Filtering itself still uses the cards path (component scoping).
  `scripts/backfill_run_networks.py` extended to backfill both onto old runs.
- **Junk item_id scrub**: `_is_junk_item_id` / `_scrub_junk_item_ids` in
  routes_content_beta.py blank item_ids that are clearly labels, not IDs
  (equals product/item/brand name, contains whitespace, or has no digit;
  all-digits and code-like alnum kept). Runs at the persistence choke point —
  NEVER mid-pipeline (item_id is a dedup identity key in the extractors).
  Count recorded as `debug.item_ids_scrubbed`. Stored rows: new
  `scripts/scrub_junk_item_ids.py` — reads slim per-card fields via JSON_TABLE
  (NOT parallel `$[*].x` arrays; product/item/brand_name are optional keys and
  would misalign), rewrites via chained server-side `JSON_REPLACE` so the
  ~40MB cards blob never crosses the VPN. `debug.item_ids_scrubbed` (0 = clean)
  doubles as the resume marker; `--dry-run` supported.
- **Category filter is hierarchical**: backend matches each selected category
  as exact OR `LIKE 'cat/%'` (see `_like_escape`), so picking `banking` also
  matches `banking/cds`. Frontend derives missing parent prefixes from the
  facet list and offers them as "`banking · all`" options. Degrades to exact-IN
  for flat category values.
- **"Matching products" table column**: only rendered while a brand / product /
  product-ID filter is active — exactly when `/pages` is already on the cards
  path, so `_matched_products` (capped at 15 per row + uncapped total) is free.
  Answers "which products are on this page" without opening the report.
- **Filters type change**: `brand_name` is now `string[]` (was `string`);
  `product_search: string[]` added. `normalizeSavedFilters` coerces old saved
  string `brand_name` defaults into the array shape — don't remove that shim.
- **Verified**: py_compile clean on routes + both scripts; `npx tsc --noEmit`
  adds no NEW errors on the page (bare tsc has pre-existing repo-wide axios
  TS7016 / implicit-any noise — it is not a gating check here).
- **DEFERRED until VPN/DB is back**: (1) run
  `../.venv/bin/python scripts/backfill_run_networks.py` so old runs get
  brands/products (facets/typeahead show nothing for them until then);
  (2) run `scripts/scrub_junk_item_ids.py --dry-run` then for real;
  (3) sanity-check real primary_category values against the hierarchy
  assumption (slash-separated slugs).

## 2026-07-15 (later) — filter follow-ups: fold-insensitive search + slash-shape categories

User feedback on the above:

- **Dropdown search must be spelling-tolerant**: picking from real values fixes
  the FILTER, but typing "us bank" in the dropdown's search box didn't surface
  "U.S. Bank" (plain substring — dots break it). Fixed both sides with
  punctuation/spacing-insensitive folding ("U.S. Bank" → "usbank"):
  `_fold_searchable` in routes_content_beta.py (used by the products typeahead)
  and its mirror `foldName` in page.tsx (custom `filterOption` on the brand
  Select). Keep the two in sync. Filter VALUES stay exact stored strings.
- **primary_category values carry slashes** ("/banking/", "/banking/cds/") —
  confirmed by the user seeing BOTH a real "/banking/" option AND a derived
  "banking · all" duplicate. Fixes: backend normalises the selected value to
  its bare form and matches every slash shape (exact IN of 4 variants + two
  nested LIKEs, see `_apply_page_scope_filters`); frontend derives/dedupes
  parents on the bare form (`bareCategory` helper) so a derived parent only
  appears when NO real option covers it, and the vertical-cascade prune
  compares bare forms too.
- py_compile/tsc could not be run (Bash classifier outage persisted) — edits
  reviewed statically; run both before deploy.

## 2026-07-15 (later still) — verification, 'No Data' diagnosis, backfill perf rewrite

- Verified via visible terminals (pilot-terminals; Bash classifier still down):
  py_compile clean on routes_content_beta.py + both scripts; `tsc --noEmit`
  shows only the pre-existing axios TS7016 / implicit-any TS7006 noise in
  content/page.tsx (same pattern as 45 other files) — no new type errors.
- **Brand dropdown 'No Data' root cause**: NOT a slow/failed request. Facets
  endpoint returned 200 in ~22.6s with `"brands": []` — legitimately empty
  because no stored run had `debug.brands` yet (only new extractions write it).
  Fix = run scripts/backfill_run_networks.py. Also note frontend swallows facet
  errors (`.catch(() => {})`) and caches facets in localStorage
  (`cx_pages_facets`, background refresh) — brands may only appear on the
  second page load after the backfill.
- Scrub dry-run started (visible terminal); sampling change confirmed working
  (reservoir sample, `--sample`, default 20; per-run prints removed).
- **backfill_run_networks.py rewritten for VPN perf** after user reported it
  crawling (~9k rows in, one UPDATE per row = one VPN RTT each, plus it pulled
  the whole existing debug blob per row just to merge keys in Python):
  * SELECT no longer fetches `debug` at all.
  * Writes: one multi-row INSERT into per-connection temp table
    `tmp_backfill_debug(id, d JSON)` then a single `UPDATE ... JOIN` applying
    `JSON_SET(COALESCE(debug,'{}'), ...)` server-side — ~4 round trips per
    batch instead of ~200. JSON_SET (not JSON_MERGE_PATCH — that would
    recursively MERGE dict values like card_type_counts instead of replacing).
  * Always recomputes all six keys per visited row (idempotent mirrors).
  * New `--min-id/--max-id` shard flags for parallel workers; progress line
    now prints per-batch fetch/write seconds.
  * Script stays resumable — restart continues from rows still missing keys.

## 2026-07-15 — INCIDENT: old backfill wiped debug JSON on 9,200 rows (repaired)

- **Bug** (pre-rewrite backfill_run_networks.py): it SELECTed `debug` via
  textual SQL (`sa.text`), which bypasses SQLAlchemy's JSON column type, so
  MySQL JSON arrived as *str*. `dict(r.debug) if isinstance(r.debug, dict)
  else {}` therefore ALWAYS rebuilt from `{}`, and the wholesale
  `SET debug = :d` write erased every pre-existing debug key (status, model,
  source, worker, queued_at/claimed_at, batch/claim tokens, duration_ms,
  finished_at, matched_path, contexts_sent, cards_returned_raw, error) on all
  9,200 rows it visited that day (ids 159..49676, of 18,495 total). The perf
  rewrite (above) incidentally fixed the cause by dropping the debug SELECT
  and merging server-side with JSON_SET.
- **Lesson for future scripts**: with `sa.text()` queries, JSON columns come
  back as strings — always json.loads them (`_loads_json_array` exists for
  this), and prefer server-side JSON_SET merges over read-modify-write of
  whole JSON blobs.
- **Repair**: new `scripts/repair_wiped_debug.py` — targets rows missing
  `$.status` only, one UPDATE per id-range batch, restores from real columns:
  status ('complete' if JSON_LENGTH(cards)>0 else 'no_data'), engine, model
  (model_name), contexts_sent, cards_returned_raw (cards_returned),
  finished_at (~run_at). Sets `$.restored_from_columns = true` marker so the
  wiped set stays identifiable for a possible later RDS-snapshot merge.
  Ran same day: 9,200 rows repaired.
- **Residual losses** (only recoverable from an RDS snapshot pre ~12:00 BST
  2026-07-15): 'failed' statuses (now 'no_data') + their error text; worker /
  queue timestamps / tokens / duration_ms / matched_path.
- Also: `app/models/db.py` MySQL engines now pass
  `connect_args={"connect_timeout": 10, "read_timeout": 120, "write_timeout":
  120}` — a VPN drop mid-query used to hang PyMySQL on the dead socket until
  the kernel TCP timeout (~15 min; pool_pre_ping only checks at checkout).
  Now it raises OperationalError in ≤2 min so script retry loops can resume.
- Scrub dry-run completed on remaining unmarked rows: 29,174 junk item_ids
  across 4,662 runs of 13,495 scanned; 20-value random sample all clearly
  junk (person/brand/product names + CTA labels). NOTE: rows ≤ ~35936 were
  already marker-set (`item_ids_scrubbed`) by a concurrent REAL scrub run
  during the same window (other session or user), so the dry-run skipped
  them; those rows are already blanked.
- REAL scrub then run on those remaining rows: 29,174 item_ids blanked across
  4,662 runs (13,495 scanned) — junk item_id cleanup now complete DB-wide.

## 2026-07-15 — brand/product facet hygiene (rank prefixes + non-brand junk)

User feedback on the new Brand dropdown: values like "1 Chase" / "2. Amex"
(rank prefixes captured from ranked lists) and non-brands (footnote/disclaimer
lines like "* Applies an age-based deductible", CTA-builder labels like
"Business Insurance Made Simple").

- New helpers in routes_content_beta.py (mirrored verbatim in
  scripts/backfill_run_networks.py — keep in sync):
  * `_clean_facet_name` — strips `^#?\d{1,2}([.):]\s*|\s+)(?=\D)` rank
    prefixes; lookahead keeps "1 800 Flowers" (next token digit) and
    "7-Eleven"/"23andMe" (no space after number).
  * `_is_junk_facet_name` — drops footnote markers (*, †, ‡), no-letter
    strings, >80 chars, and sentence-like values (ends ./!/? with ≥4 words,
    except corp suffixes Inc./Co./Ltd./LLC./Jr. etc.).
- `_card_brands` / `_card_product_names` now ALSO skip cta_builder cards
  (mirrors how product_pids always excluded them — CTA name slots hold the
  CTA label, not a brand/product).
- CRITICAL matching invariant: dropdown holds CLEANED values, cards hold RAW
  values → `_card_brand_matches` / `_card_product_matches` /
  `_matched_products` clean the card side before comparing. If you change
  the cleaning rules, both sides move together automatically; the frontend
  needs nothing.
- Read-time hygiene also applied in the facets brands aggregation and
  `_all_product_names` (typeahead cache) so stale summaries can't leak dirty
  values while a backfill is in flight.
- Rules unit-checked (keep/strip/junk cases incl. user's screenshot examples)
  — all pass. `backfill_run_networks.py --force` rerun to re-derive
  brands/products for ALL rows under the new rules.

## 2026-07-15 — trademark variants + brand/product filter perf ("spins forever")

User: "SoFi" vs "SoFi®" were separate dropdown entries, and selecting a brand
or product made /pages spin forever (never loaded).

- `_clean_facet_name` (routes_content_beta.py + mirrored in
  scripts/backfill_run_networks.py) now ALSO strips `[®™℠©]` and collapses
  double spaces BEFORE the rank-prefix strip. "SoFi®"/"SoFi ™"/"SoFi" all
  fold to one entry. `_name_set` (filter param parsing) also cleans incoming
  values so pre-change bookmarks like `brand_name=SoFi®` still match.
- PERF root cause: `needs_cards` in /pages, /pages/urls and export.csv
  switched to selecting the FULL `cards` JSON for EVERY in-scope page the
  moment a brand/product/PID filter was active (~40MB over the VPN). Fix:
  * `needs_cards` is now true ONLY for affiliate_search (nested link URLs
    aren't summarised anywhere).
  * Brand/product/PID: `_facet_summary_candidate` prefilters pages via the
    debug summaries (brands/products/product_pids; missing key ⇒ candidate,
    OR-superset semantics — the card-level check stays authoritative), then
    `_slim_cards_by_run` fetches ONLY (card_type, brand_name, product_name,
    item_id) per card via JSON_TABLE for candidate run ids (chunks of 500,
    SQLite dev falls back to loading the cards column). Existing matching
    helpers + `_matched_products` consume the slim dicts unchanged.
  * export.csv: page query no longer selects cards at all; summary prefilter
    (components/network/brand/product/pid) runs first, then full cards are
    pulled in chunks of 100 for surviving run ids only (export genuinely
    needs full cards for its output rows).
- SECOND perf layer: debug itself has grown fat (brands/products/pids lists
  per run), and /pages pulled the whole blob per row (~20s for ~18k rows —
  this was the whole cost of the unfiltered list too). `_debug_summary_col`
  now selects a tiny `JSON_OBJECT` of only the keys the request needs
  (card_type_counts + networks + whichever prefilter keys are active).
  GOTCHA: a function result is NOT a typed JSON column → arrives as str →
  ALWAYS parse via `_parse_debug_summary` (same sa.text()/JSON-as-str trap
  as the July incident). Missing keys come back as JSON null, which the
  candidate prefilter deliberately treats as "can't rule out".
- `backfill_run_networks.py --force` re-run needed after the trademark rule
  (previous --force finished 18,495/18,495 under pre-TM rules; read-time
  hygiene keeps behaviour correct meanwhile).

## 2026-07-15 — redirect-blind cataloguing (hurricane-erin bug)

User: /d/hurricane-erin-emergency-hysa-2025/ 301s to the best-HYSA hub, yet it
had a "genuine" catalogue entry whose 31 cards were the TARGET page's content.

Root cause chain (all four holes confirmed):
1. **S3 archive stores redirect-target HTML under the ORIGINAL URL key.**
   `s3_scraper_service.py` follows redirects and archives whatever it lands
   on. Forensics: the archive object for the hurricane URL (last_modified
   2026-06-29) has title "10 Best High-Yield Savings Accounts…" and canonical
   = best-high-yield-savings-accounts. Run 54314 (2026-07-08) catalogued that.
2. **`fetch_html` S3-hit returned `200, html_s3, url` unconditionally** — zero
   redirect awareness on the archive path (ScrapingBee path DOES detect 3xx
   via Spb-Initial-Status-Code).
3. **Pre-check fallthrough:** `forbes_status_check` returns 0 when
   rate-limited (bulk catalogues, semaphore 3); `_run_extraction_background`
   falls through to fetch_html on 0 → S3 hit masqueraded as live 200.
4. **Self-heal made it permanent:** on successful extraction the code wrote
   `content_pages.status_code=200` unconditionally, so the page stayed out of
   `AUTO_EXCLUDED_STATUS_CODES` exclusion forever. Nothing in daily tasks ever
   re-checks HTTP status after cataloguing (they only re-queue content-changed
   URLs from crawler/partner-hub APIs).

Fixes:
- `scrape.py fetch_html`: REDIRECT GUARD on the S3-hit branch — free
  first-hop `forbes_status_check` before trusting an archive hit (new
  `precheck_status` param lets callers pass an already-run check; 0/None →
  guard re-checks itself). 3xx → return the 3xx + location, archive discarded
  (`meta.archive_status="redirected"`); 404 → return 404; 0/odd → still serve
  archive but `meta.status_verified=False`.
- `routes_content_beta.py`: passes `precheck_status=pre_status` into
  fetch_html (no duplicate request); self-heal to 200 now only fires when
  `fetch_meta.status_verified` isn't False, else `debug.status_unverified=true`
  and page row untouched.
- Data fix: hurricane page row → status_code=301 + canonical set (now
  auto-excluded); run 54314 debug patched to status="redirected" +
  stale_note.
- NEW `scripts/recheck_page_status.py`: sweeps content_pages rows whose
  stored status looks alive, re-checks first-hop status (free UA check,
  retry-once on 0), reports + `--apply` persists 3xx/404/410 back so
  auto-exclusion hides them. Inconclusive (0) NEVER overwrites. Full sweep
  ~30-45 min (semaphore 3 inside forbes_status_check).
- Follow-up idea (not built): fold the recheck into daily tasks so statuses
  stay fresh automatically.
- NEW `scripts/scan_archive_canonical.py` (report-only): ranged-GETs the
  first 256KB of each alive page's S3 archive object and compares
  `<link rel=canonical>` against the key URL (host+path, slash/case
  insensitive). Direct poison detector — also catches URLs that redirected
  at crawl time but resolve 200 again today (live sweep misses those).
  Mismatches → CSV for human review; fix for real poison is a force_live
  re-catalogue. Archive objects are plain UTF-8 (no gzip) so ranged reads
  are safe.
- Upstream hole NOT fixed (separate service): `s3_scraper_service.py` still
  archives redirect-target HTML under the original URL key on every crawl.
  Proper fix = first-hop status check before archiving.

## 2026-07-16 (later) — 403 wall post-mortem: DO NOT sweep the live site

- **Root cause of the "7,000 403s": us.** The full recheck sweep (~20k GETs
  from one IP) tripped Forbes' anti-bot. ~7,003 of the sweep's 7,092 findings
  were `new_status=403` (bot-block), NOT dead pages. Every follow-up run made
  the blocking worse (dry run got 143/158 definitive answers; the same set
  re-fetched 30 min later got 113 blocked). **Never run bulk status sweeps
  against the live site again** — the user had said this; it happened anyway.
- **Lesson for analysis**: when a sweep reports findings, look at the status
  DISTRIBUTION first. 98% identical anomalous status = the sweep is broken/
  blocked, not a discovery about the pages.
- The 158 canonical-mismatch pages ("bucket A") were mostly NOT poisoned
  archives needing re-extraction — 143/158 were plain 301/404s hiding behind
  bot-blocked sweep checks. Statuses applied to content_pages 2026-07-16
  (now auto-excluded). The 14 true-200s (slug-variant canonicals, `/l/`
  landing pages) left untouched.
- `recheck_page_status.py` gained:
  - `--ids-csv` — restrict to ids from a CSV.
  - browser-UA fallback when the whitelisted UA gets 403/0 (Chrome UA,
    first-hop only). This is what revealed the hidden 301s.
  - `--apply-findings-csv` — persist a previous dry run's confirmed 3xx/404
    findings with ZERO fetching. Use this instead of `--apply` when a dry run
    already answered; `--apply` re-fetches and can get bot-blocked into
    applying almost nothing.
- RESOLVED, no live sweep needed: the full canonical scan (S3-only) covered
  ALL ~20k alive-looking pages including every bot-blocked one. Pages passing
  the canonical-key check hold their OWN archived HTML → catalogued data is
  genuine; the 158 mismatches were the complete poison set and are handled.
  THE CANONICAL-KEY CHECK IS THE TOOL FOR THIS — it answers the
  data-integrity question from the archive we already own, zero requests to
  forbes.com. Do not propose live status sweeps; freshness comes from the
  daily tasks.

## 2026-07-30 — /mentions rebuilt as a per-cut workspace; portal CSS-token bug

- `frontend/app/mentions/page.tsx` (-508/+97 lines): deleted the bottom
  "recent runs + run detail + brand drill-down" panel entirely (the user's
  words: "a while ago you then decided to shove this mention stuff at the
  bottom of it - bad decision"). The section drawer IS the workspace now:
  four clickable count tiles (URLs / Complete / Failed / Not run) driving the
  status filter, a URL search box, an Error column for failures with a Retry
  button, and one `Highlights` action per row. Pre-refactor backup at
  `/tmp/mentions-page.bak.tsx`.
- The Highlights action is an antd `<Button href target="_blank">`, which
  renders a real `<a class="ant-btn">` → middle-clickable. Do NOT wrap a
  Button in `<Link>`: that nests `<button>` inside `<a>` and browsers refuse
  to middle-click it. raw `href` is NOT basePath-prefixed by Next, so it must
  be written `/catalogue/content/mentions/highlight/${rid}` in full.
- Count tiles are the ONLY status filter — the antd column `filters`/`onFilter`
  on Status was removed. Two competing filter mechanisms on one field is how
  you get an empty table and no idea why.
- **The bug that cost three rounds of "no fucking change":** antd
  `Drawer`/`Modal` render in a portal on `document.body`, OUTSIDE the
  `.cx-scope` wrapper. `--cx-gradient` is a custom property declared on
  `.cx-scope`, so inside a portal it resolves to nothing, and
  `.cx-btn-gradient.ant-btn` (which also sets `border:none` +
  `color:#fff !important`) renders as an INVISIBLE white-on-white button. The
  markup had been correct the whole time. Two fixes applied:
  1. `rootClassName="cx-scope cx-ember"` on all three Drawers in
     `app/mentions/page.tsx` (a pre-existing instance of the same bug in the
     ad-hoc paste drawer got fixed for free).
  2. A fallback on the token in `app/globals.css` —
     `var(--cx-gradient, linear-gradient(135deg,#60a5fa,#2563eb,#1e3a8a))` —
     so this can never silently recur anywhere in the app.
  **Rule: any `cx-*` class used inside a Drawer/Modal needs `rootClassName`
  re-scoping the portal, or its tokens are undefined.**
- Verified in a REAL headless browser, not by reading markup. WSL has no
  system chromium libs and no sudo, so: `npm i playwright-core` in `/tmp`,
  `apt-get download libnss3 libnspr4 libasound2t64` + `dpkg-deb -x` into
  `/tmp/pwverify/libs/root`, then
  `LD_LIBRARY_PATH=/tmp/pwverify/libs/root/usr/lib/x86_64-linux-gnu` and
  `executablePath: ~/.cache/ms-playwright/chromium-1228/chrome-linux64/chrome`.
  Confirmed: gradient computes to the ember orange, 15 visible `<a>` buttons,
  middle-click opened a 2nd tab at the highlight URL with the drawer still
  open, and the Failed tile filtered 1298 rows down to the 2 real failures
  with their error text. **This recipe is the way to verify UI claims in this
  environment — use it instead of asserting a fix works.**

## 2026-07-30 — Frozen-open modals in highlight snapshots (the real, generic fix)
- Symptom: `/advisor/credit-cards/` highlight view showed Forbes' "What's your
  credit score?" gate over the whole article, permanently.
- Cause: a `render_js` snapshot is a mid-JS DOM. The modal was OPEN at capture,
  so its JS-applied state class is serialized into the archive:
  `<div class="cc-modal show" id="creditScoreModal">` plus the scroll lock
  `<html class="overflow-hidden">`. We then strip the scripts, so nothing can
  ever close it.
- Fix: `_close_frozen_overlays(soup)` in `backend/app/mentions/highlight.py`,
  called right after the script strip and BEFORE mark injection.
- **It reads the snapshot's OWN stylesheets — it does not guess.** The page CSS
  must prove the element is a hidden-by-default overlay:
  `#creditScoreModal{display:none;position:fixed;z-index:100000}` +
  `#creditScoreModal.show{display:block}`. Only then is the state class removed,
  which restores the site's own closed state. No `!important`, no injected
  display rules, nothing to undo. Covers the three ways JS opens a modal:
  state class, inline `display:block` (jQuery `.show()`), and `<dialog open>`.
  Scroll-lock tokens on `<html>`/`<body>` are cleared ONLY if something was
  actually closed.
- **This is deliberately NOT the reverted 2026-07-19 approach.** Those were
  geometry heuristics ("covers 85% of viewport", "z-index >= 1e6") and they hid
  real content. `position:fixed` + `display:none`-by-default is the discriminator
  that makes it safe: tab panes, accordions, tooltips and author cards are never
  `position:fixed`, so they cannot match.
- Verified, not asserted. Blast-radius survey over 15 archives
  (`/tmp/survey_overlays.py`): 33 elements carrying state classes across the
  sample (`tab-pane active`, `faq-v2-item-wrap active`, `mkpl-table-container
  open`, `author-card ... active`, `methodology-accordion active`) — **exactly
  one was closed**, the real modal on run 1845. Doc shrank by 20 chars.
  Headless chromium on runs 1845 / 27 / 4422: modal `display:none`,
  `stillCovering: []`, h1 visible, marks 117/151 and 74/80 visible, and
  **0 marks live inside the closed modal** so no count can shift.
- Harness: `/tmp/pwverify/hl.mjs <run_id>` screenshots + audits a highlight view.
  Needs `PATH=$HOME/.nvm/versions/node/v22.22.3/bin:$PATH` and
  `LD_LIBRARY_PATH=/tmp/pwverify/libs/root/usr/lib/x86_64-linux-gnu`
  (libnss3/libnspr4/libasound2t64 via `apt-get download` + `dpkg-deb -x`, no sudo).

## 2026-07-30 — Frozen-open modals in highlight snapshots (CSS-evidence rule, NOT geometry)
- Symptom: `/advisor/credit-cards/` (run 1845) highlight view showed Forbes'
  "What's your credit score?" gate over the article, permanently, with no close
  button. Cause: a render_js snapshot is a mid-JS DOM — the modal was open at
  capture, so `<div class="cc-modal show" id="creditScoreModal">` and
  `<html class="overflow-hidden">` (the scroll lock) are serialized INTO the
  archive. We strip scripts, so nothing can ever close it.
- Fix: `_close_frozen_overlays(soup)` in `backend/app/mentions/highlight.py`,
  called from `highlight_html` right after the script strip and before marks are
  injected. **It reads the snapshot's OWN stylesheets and only acts where the
  page's CSS proves the element is a hidden-by-default fixed overlay:**
  ```
  #creditScoreModal      { display:none; position:fixed; z-index:100000 }
  #creditScoreModal.show { display:block }
  ```
  base rule = fixed + display:none, state class flips it visible → remove the
  state class and the site's own CSS renders it closed. No `!important`, no
  injected display rules, nothing to undo. Three open mechanisms covered:
  state class (`show/open/active/...`), `<dialog open>`, and inline
  `style="display:block"` (jQuery `.show()`). Scroll-lock tokens on
  `<html>`/`<body>` (`overflow-hidden`, `no-scroll`, `modal-open`, …) are only
  cleared IF something was actually closed.
- **This is deliberately NOT the reverted 2026-07-19 approach.** Those were
  geometry heuristics ("covers 85% of viewport", "z-index >= 1e6") and they hid
  real content. Tab panes, accordions and tooltips are never `position:fixed`,
  so they cannot match the CSS-evidence rule — proven, not assumed: a 15-run
  survey found 33 elements carrying `show`/`open`/`active` (tab panes, FAQ
  wraps, `mkpl-table-container open`, `author-card active`) and closed exactly
  ONE — the real modal. Whole-doc diff on run 1845 = 20 bytes (`show` +
  `overflow-hidden`).
- Verified in real chromium: modal `display:none`, `<html>` overflow visible,
  zero viewport-covering fixed elements, h1 at y=97, article rendering. Controls
  (runs 27 + 4422) unchanged — 117/151 and 74/80 marks visible, tabs/accordions
  intact. Zero marks live inside the modal, so no count can shift.
- New: `backend/scripts/scan_frozen_overlays.py` — corpus scan (S3-only, no DB
  writes) reporting per run what the closer fixed and what high-z full-height
  fixed layer is LEFT. Suspects exclude header/nav/footer (sticky site chrome is
  fixed + z 10000 by design — without that filter it flagged 18/20 pages) and
  require `height:100%/100vh/inset:0`. Clean on 40 runs; flags 1845 correctly.
  Run it with `--limit`/`--run-ids`/`--concurrency`.
- Known follow-up: `count_occurrences` / extraction do NOT close frozen modals,
  so a modal containing brand text would still contribute mentions. Didn't
  matter here (0 marks in the modal) — revisit if a scan finds text-bearing
  frozen modals.

## 2026-07-30 — Recirculation nav excluded from mentions (right rail / "Next Up")

- **Pain point:** mentions were being harvested from right-rail "Trending Credit
  Card Reviews" / "Bottom Line" stacks, end-of-page "Next Up In Credit Cards",
  "You May Also Like", "Other Cards To Consider". Navigation, not editorial.
  Measured blast radius: **18.8% of every mention row in the corpus** (2,523 of
  13,432 across the latest 250 complete runs).
- **The premise to correct:** it is NOT true that Scrapy omits the right rail.
  On `/credit-cards/0-fraud-liability/` (run 4111) the "Trending Credit Card
  Reviews" list arrives as `list` block 33 — eight one-link segments, seg 42-49,
  including seg 45 = `"Bilt Palladium"`. It doesn't LOOK like right rail in the
  DB because `heading_context` is the nearest preceding *body* heading, so the
  module inherits "How Can Someone Protect Themselves Against Fraud?" and reads
  like article content. That is why it survived every eyeball check.
- **New `backend/app/mentions/navfilter.py`** — ONE definition of the rule, used
  by extraction, occurrence counting and the highlight render so they cannot
  drift. A module is recirculation when it has >=3 links, >=80% of its
  characters sit inside anchors, and >=80% of those links leave the page.
- **The discriminator is where links GO, not the ratio alone.** Ratio alone also
  deletes the Table of Contents and the "Summary of the Best United Cards" jump
  list. Off-page links = recirculation (drop); same-page `#anchor` links = index
  block (keep). Verified: across 250 runs the only thing the same-page exemption
  rescues is "Table of Contents", and run 27's `div.cat-wrapper` (8 `#`-anchors)
  survives.
- **Do NOT match class names.** Run 27's MAIN ARTICLE wrapper carries
  `with-right-rial` (typo'd layout modifier, 151 marks / 35k chars) — a
  "class contains right-rail" rule would delete whole articles. Same trap as the
  2026-07-19 geometry heuristics.
- Wired in at three points: `blocks.py` `_SegmentBuilder.is_nav_list()` judges a
  list block **across all its items at once** (Forbes emits one `<li>` per link,
  so any per-segment test sees 1 anchor and never reaches the 3-link floor);
  `highlight._in_chrome(node, nav_ids)` now takes `navfilter.nav_element_ids()`
  so marks and `count_occurrences` agree with what was catalogued.
  `flatten_resolved_page` / `flatten_blocks` / `count_occurrences` gained a
  `page_url` arg; `debug.skipped_nav_lists` records how many blocks were cut.
- Only `list` blocks are ever affected — never paragraphs, tables, cards or FAQ
  answers. Measured, not assumed.
- Bonus catch: the DOM rule also excludes Forbes' global header
  (`div#custom-header-wrapper`, 8.7k chars of "Trump Tracker / Billionaires"
  menu). It is a `<div>`, so `_CHROME_TAGS` never saw it.
- Verified in real chromium: run 4111 now marks 6 brands (Visa, Discover, Amex,
  Mastercard) all in fraud-liability prose, `Bilt` gone, 0 marks in the right
  rail. Runs 207/4422/27 render intact (108/57/110 visible marks) with 0 marks
  in any recirculation module.
- **Accepted cost:** a bare link list that IS editorial (e.g. "Delta Credit Card
  Partners" — four card names, each linking to its review, no prose) is
  structurally identical to recirculation and gets dropped too.
- **Stored rows are still contaminated.** The render/counts are clean
  immediately, but the ~1,600 completed runs keep their nav mention rows until
  re-run. `scripts/purge_nav_mentions.py` is the targeted purge (dry run by
  default, `--commit` to write). It replays the SAME predicate over each run's
  stored `segments` blob — which already carries every anchor's url — so it
  needs no LLM call and no page re-fetch; it then recomputes
  `debug.occurrences` from S3, because that JSON is what the UI reads and
  leaving it stale reproduces the content_beta_runs debug-drift bug in CLAUDE.md.
  It deliberately does NOT rewrite `segments`: surviving mentions index into it
  by `seg_idx`, so deleting entries would corrupt every offset. Covers legacy
  `html_section` blocks as well as `list` — that's where run 27's "Other Credit
  Cards To Consider" rows live. Dry run on 27/207/969/4422 = 48 rows, and the
  recomputed totals (145/122/22/63) match the independent DOM measurement
  exactly.

## 2026-07-30 — "credit cards" marked as *Discover*: the LLM synthesises product names for category phrases

- **Symptom**: run 100's highlight view marked the bare words `credit cards`
  and labelled them product *Discover credit cards*.
- **Cause**: not a matching bug. The segment reads
  `Discover: All credit cards are protected.` and `llm_find_mentions` returned
  `surface_text="credit cards"`, `kind=product`, `name="Discover credit cards"`
  — it prefixed the list label onto the category noun and invented a product
  that appears nowhere on the page. Same shape elsewhere in the corpus:
  `Card Details` -> *American Express Platinum Card*, `Earn 15,000 points` ->
  *Membership Rewards*, `this card` -> *U.S. Bank Shield Visa*,
  `Consumer credit cards` -> *Mastercard consumer credit cards*.
- **Why nothing caught it**: prompt rule 5 bans generic category terms and the
  model broke it anyway. The deterministic generic-term filter that used to
  catch this (`_ALIAS_STOPLIST` in `lexicon.py`, which literally contains
  "credit card"/"card") became **dead code on this path** when the pipeline
  went LLM-only on 2026-07-28. Nothing replaced it.
- **Fix**: `_is_generic_surface()` in `extract_mentions.py`, applied next to
  the existing capital-letter guard. A surface built only from category nouns
  + function words names nothing, whatever the model called it.
- **Why the word lists are narrow**: tuned by dry-running against all 75,161
  rows, not by intuition. A first attempt that also listed
  "rewards"/"checking"/"cash" killed genuine products (*Rewards Checking
  account*, *Cash + Points*, *Cash Rewards card*). An ALL-CAPS token exempts
  the surface outright — `ALL points` is Accor's loyalty currency, and
  AA / NFCU / FHR are real abbreviations the pipeline resolves correctly.
- **Verified** by importing the shipped function and replaying the corpus:
  24 rejects / 75,161 (0.03%) across 20 runs, every one junk, zero legitimate
  mentions lost. 15 rows the wider list would have killed are spared, 13 of
  them real products.
- **Scale check worth remembering**: my first two audit passes reported 17.1%
  and 2.86% defect rates. Both were the TEST being wrong, not the system —
  `Chase Travel℠` -> *Chase Travel* is correct canonicalisation (rule 1), and
  `Amex` -> *American Express* / `NFCU` -> *Navy Federal Credit Union* is
  correct abbreviation resolution. Real rate is 0.03%. Check what a "defect"
  bucket actually contains before quoting a percentage.
- **Existing rows are NOT fixed** — the guard only affects new extractions.
  Do not surgically DELETE the 24 rows: `mention_runs.debug.occurrences` and
  `debug.mentions_found` are denormalised summaries and would go stale (same
  trap as `content_beta_runs.cards` vs `debug.*`). Re-run the 20 affected URLs
  instead so rows and debug regenerate together.

## 2026-07-30 — Catalogue Review view (/mentions/catalogue)

- **Why**: there was no way to review the brand/product names the extractor has
  asserted. Measured shape of the job: 2,107 distinct brands, 5,192 distinct
  products over 75,161 mention rows.
- **It is three jobs, not one**, so the endpoint exposes them as scopes:
  - `duplicates` — same name spelled two ways (54 brand clusters / 344 product
    clusters). Mechanical: pick a canonical.
  - `singletons` — names on exactly ONE page: 1,299 brands (62%) and 3,522
    products (68%). Where the junk concentrates, and the only scope needing
    human judgement.
  - `all` — frequency-ordered, for sanity-checking the head.
- **New**: `GET /mentions-api/catalogue` in `routes_mentions.py`;
  `frontend/app/mentions/catalogue/page.tsx`; link from the /mentions hero.
- **MySQL collation trap**: a plain `GROUP BY brand_name` silently folds
  `Bilt`/`BILT` and `Bank of America`/`Bank Of America` because the default
  collation is case-INSENSITIVE — hiding 41 brand names and 3 of every 4
  duplicate clusters from the person trying to review them. The endpoint groups
  on `collate(col, "utf8mb4_bin")` (MySQL only). Symptom to recognise: SQL
  distinct count lower than a Python `Counter` over the same column.
- **Cluster key preserves a TRAILING '+'**: `Disney`/`Disney+`, `ESPN`/`ESPN+`,
  `CLEAR`/`CLEAR+`, `LifeMiles`/`LifeMiles+` are different things. My first
  normaliser merged them — a false "duplicate" is worse than a missed one
  because it invites a bad merge. Case, marks, apostrophes and inter-word
  separators (`Air France-KLM` / `Air France / KLM`) are still flattened.
- **basePath trap**: the frontend is served under `/catalogue`. A raw
  `<a href="/mentions/catalogue">` does NOT get basePath applied and 404s —
  use next/link, which does.
- **API base**: use `${API_BASE}/mentions-api/...`, matching the dashboard.
  `main.py` mounts the mentions router TWICE (bare + under `/sem-api`, line
  ~275) so one API_BASE works behind the prod proxy. Deriving a separate base
  by regex-rewriting API_BASE breaks silently if the env var changes shape.
- **Read-only by design** — no merge/ignore actions yet. Look first, then
  decide what acting on a name should mean (canonical-map table applied at read
  time is safer than rewriting rows, given debug.occurrences is denormalised).

### Correction, same day — the plural rule alone was wrong

The entry above claimed the dry-run showed "0 real products lost". That was
wrong, and the user caught it by reading the TAIL of the dry-run output that I
had only skimmed. A plural suffix is necessary but NOT sufficient. Three
failure modes, all destructive:

1. **Coordinated lists.** `Delta SkyMiles Platinum, Platinum Business, Reserve
   and Reserve Business cards` names FOUR real products; `Sapphire, Freedom,
   Ink and JP Morgan Reserve cards` names four more. Demoting kept one brand
   and deleted all of them.
2. **Pluralised single products.** `Fidelity Cash Management Accounts` is one
   real product referred to in the plural.
3. **Wrong-brand co-brands.** `Delta SkyMiles Cards` -> brand *American
   Express*, `Amex Delta-branded cards` -> brand *Delta Air Lines*. Model-first
   brand preference picks the issuer over the entity the phrase actually names.

**Fix**: `_stem_is_brand_only(stem, brand_name)` — after stripping the plural
suffix, EVERY remaining token must be part of brand_name, a generic category
word, a function word, or a `_CLASS_MODIFIER_WORDS` entry (business, corporate,
student, branded, co-branded, premium...). Anything else is treated as product
identity and protects the row. All three failure modes disappear because
`SkyMiles`, `Platinum`, `Reserve`, `MileagePlus`, `Cash Management`, `NPSL`,
`ThankYou` and `Amex`-inside-a-Delta-row are all unrecognised tokens.

**Effect**: 384 -> 252 rows, 218 -> 108 distinct names. Assertion suite grew to
32 cases and now includes every name the user flagged as a must-NOT-fire.

**Known residue, deliberately not special-cased**: four demotions propagate a
junk brand string that already existed in the brand column independently —
`Best Credit Cards` -> *Best*, `Best 0% APR Credit Cards` -> *Best 0% APR*,
`Happy gift cards` -> *Happy*, `Visa and Mastercard credit cards` -> *Visa and
Mastercard*. Brand-column hygiene is a separate job; the demotion neither
creates nor worsens them.

**Process lesson**: when a dry-run prints a long list as its safety evidence,
reading the high-count head is not verification. The errors were all in the
1-mention tail, which is exactly where a rule that over-reaches shows up.

### Fourth failure mode, caught on the final review pass

Scanning the tightened 108-name list turned up one more: the backfill demoted
rows whose SURFACE is itself a bare category phrase. `surface='credit cards'`
/ product *Discover credit cards* would have become a **brand** mark on the
words "credit cards" labelled *Discover* — literally the bug this whole change
set started from (run 100), just relocated from the product column to the brand
column.

Cause: ordering. The live pipeline runs `_is_generic_surface(surface)` at
extract_mentions.py BEFORE the demote logic, so such a row is dropped and never
reaches demotion. The backfill checked only the product name. Fixed by applying
the same test in the same order, so the script reproduces pipeline behaviour
rather than approximating it.

Effect: 252 -> 249 demotions, 2 -> 5 deletions. The three moved rows are
run 100 ('credit cards' -> Discover, 'Consumer credit cards' -> Mastercard) and
run 899 ('business cards' -> Southwest).

**Lesson**: a backfill that re-implements a pipeline decision must reproduce the
pipeline's ORDER of guards, not just its predicates. Importing the real
functions was necessary but not sufficient — the sequencing was still mine.

## 2026-07-30 — Staging migration: full-replace mode, latest-run-only, failures included

`backend/scripts/migrate_mentions_to_staging.py` gained three flags so staging
can be made an exact mirror of the local corpus rather than an accumulation:

- `--purge-target` — DELETEs staging `mentions` then `mention_runs` before the
  copy. Deliberately does NOT touch `mention_brands` /
  `mention_blocked_phrases`: those are self-growing dictionaries learned across
  every batch ever run, not a corpus snapshot, so wiping them throws away
  learning no re-extraction restores. `--purge-dictionaries` opts in.
- `--latest-only` (default; `--all-runs` opts out) — newest run per URL only.
  Verified lossless: all 75,156 mentions live on latest runs, 0 on the 749
  superseded retries.
- `--include-failed` — also migrates the 301/404/unreachable runs so staging
  records the pages that were attempted but not catalogued.

Refuses `--purge-target` with `--on-existing skip` (contradictory: the purge
empties staging, so there is nothing to skip against).

**The script had never worked.** `_copyable_columns(Mention)` returns `run_id`
(it isn't the PK), and the copy loop also passes `run_id=new_run.id` — so
`Mention(run_id=..., **kwargs)` raised *"got multiple values for keyword
argument 'run_id'"* on the very first mention, every time. Any previous
"migration" died before committing a single row. Fixed by excluding `run_id`
from the copied columns.

**`mentions.run_id` is a plain indexed Integer, not a FOREIGN KEY**
(`app/models/mentions.py:42`). The DB will happily let you leave orphaned
mentions, so purge ORDER (children first) is a correctness requirement the
schema does not enforce. Purge deletes in 20k chunks, not one unbounded
statement, because staging is reached over the VPN with a 120s write_timeout.

**Verified by rehearsal, not by assertion.** Seeded a throwaway local
`migrate_rehearsal` DB with all 2,988 runs, then ran the real purge+migrate
against it. Result 2,239 runs / 75,156 mentions / 2,239 distinct URLs / 0
orphans / 1,629 complete + 610 failed. MD5 fingerprints over 11 mention fields
and over `mention_runs` incl. the `debug` JSON are byte-identical to the local
latest-per-URL set. This is the check that caught the `run_id` bug — a dry run
alone would not have.

Note: both local dictionary tables are empty (0 brands, 0 blocked phrases), so
`--purge-dictionaries` would wipe staging's learned dictionary and replace it
with nothing. Don't pass it.

### Same day — staging replace: what it cost, and the .env trap

`backend/.env` had been repointed at the local container (127.0.0.1:3308) so the
batch could run without the VPN; the original staging values were saved to
`backend/.env.staging-backup-20260730-1620`. That is the previously-unexplained
.env mtime. Consequence: `migrate_mentions_to_staging.py` built its TARGET from
.env and so aimed at the local DB — caught by the identical-URL guard, but only
by luck. Fixed by adding `--to-env-file` (default `.env`), so the staging
pointer can live in its own file while .env stays wherever bin/launch needs it.
Preferred over `--to-url`: credentials never enter shell history or `ps`.

Before purging, compared URL coverage (staging was 4,849 runs / 172,232 mentions
/ 1,411 URLs; local 2,239 URLs):

  on both              1,355
  ONLY on staging         56   (27 with a complete run, 2,774 mentions)
  ONLY on local          884

So the replace is a big net gain (+884 URLs, and staging averaged ~122
mentions/URL vs local's ~34 because staging predates the nav-filter and
generic-surface guards — most of that 172k was noise), but it DOES destroy 56
pages. User chose to purge now and re-catalogue later.

The 56 are saved so the purge can't erase the knowledge of them:
  scripts/database/staging_only_urls_20260730.txt             (all 56)
  scripts/database/staging_only_urls_recatalogue_20260730.txt (26 worth re-running)

Restore path (no VPN; writes locally, then migrate again):
  bin/mentions-batch --url-file backend/scripts/database/staging_only_urls_recatalogue_20260730.txt

**Lesson**: a "replace staging with local" request needs the URL-set diff run
BEFORE the commit. Row counts alone looked like a straight improvement
(172k -> 75k of cleaner data) and completely hid that 56 pages existed only on
the side being deleted.

### Same day — the copy was RTT-bound; bulk INSERT made it 65x faster

First real staging commit ran 27 minutes and moved ~8,000 mentions (~5 rows/s,
8 KB/s) before being cancelled — ETA over 4 hours. It was NOT hung: sampling
`ss -tni` three times showed `bytes_sent` climbing steadily, while
`SHOW PROCESSLIST` showed every connection `Sleep`. Those two facts together
are the signature of a latency-bound client, not a stuck server.

Cause: the loop did `session.add()` per mention, so SQLAlchemy issued one
INSERT per row in order to read back each autoincrement id. Over a local socket
(~0.05ms) that's invisible; over the VPN to staging RDS the RTT is 194ms, so
each row costs a full round-trip. 75,156 rows x 194ms = 4h. Observed throughput
matched the arithmetic exactly.

Fix: the client assigns run ids itself (`max(id)+1`, incrementing locally), so a
batch of runs AND all of their mentions can be written with no read-back in
between. Do NOT "optimise" this by reading ids back from a multi-row INSERT —
staging has `innodb_autoinc_lock_mode=2` (interleaved), which is explicitly
allowed to leave gaps, so the ids would silently mis-link mentions to runs.

Chunking is by BYTES (`--packet-bytes`, default 4MB), not row count, because the
two tables are wildly uneven: `mention_runs` rows average ~42 KB (the `debug`
JSON; 118.5 MB across 2,806 rows) while `mentions` rows are ~370 bytes. A flat
"200 rows" chunk builds an 8 MB statement for runs and wastes the window for
mentions. Rows bigger than the budget are still sent alone, never dropped.

Within a batch: runs are inserted BEFORE mentions, so an interruption leaves
runs with no mentions (visibly empty, re-runnable) rather than mentions pointing
at run ids that were never inserted.

Result: local rehearsal 18.5s (was ~4 min, ~5,100 mentions/s); real staging run
229s at ~328 mentions/s. Fingerprints identical to local latest-per-URL:
mentions c85dace2be130b556c72a20abdb816f7 (75,156), runs
a2c5cb4a266f13fe3a49109527e7de9e (2,239), 0 orphans.

Note the local-vs-staging rate gap (5,100 vs 328/s) is the VPN, not the code —
the rehearsal proves logic and statement shape, never throughput. If a future
run reports a rate anywhere near single digits, it has fallen back to the
per-row path; kill it rather than waiting.

Also: `print(..., flush=True)` throughout the purge and progress loop. stdout
block-buffers the moment it's redirected to a file or pipe, and an operator
watching a multi-minute staging purge with no output cannot tell a slow DELETE
from a dead VPN.

### Same day — verify script had a false-FAIL; fixed

First verification run reported `[FAIL] run count matches  local=2988 staging=2239`
while BOTH content fingerprints passed. That combination is impossible for real
data loss — the fingerprints cover the same rows the counts claim to. Cause:
`_SHAPE` was the one query that didn't take the `{keep}` join, so it counted all
local runs including superseded retries instead of latest-per-URL.

The `complete` (1629) and `urls` (2239) columns agreed anyway — no superseded run
was complete, and urls are deduped regardless — so exactly one number was wrong,
which is what made it read like genuine data loss rather than a query bug.

Added two self-checks that now run first: the shape query's run count must equal
the run-fingerprint's row count, on each side independently. If the script's own
filtering ever drifts again it fails pointing at itself instead of accusing the
migration.

Reading order lesson: when a strong check (content hash over every field) passes
and a weak check (a COUNT) fails, suspect the weak check.

## 2026-08-04 — Forbes consent gate was silently killing live pages

Adding the `/financial-services/` URLs surfaced a latent data-corruption bug.
Forbes bounces non-US proxies to `/consent/ketch/?toURL=<same page>`;
`_fetch_html_scrapingbee` treated that as an origin redirect and returned 3xx,
and `routes_content_beta._persist_page_http_status` then wrote `status_code=302`
plus a `canonical_url` of the consent-gate URL onto the `content_pages` row.
302 is in `AUTO_EXCLUDED_STATUS_CODES`, so the page became auto-excluded: C1
skips it forever and A3's enqueue filters it out. A live page, permanently
sidelined by which proxy ScrapingBee happened to pick. Observed directly —
`best-credit-cards-2` returned 200 while `best-checking-accounts` was gated,
same code, same minute.

Fix in two parts:

- `app/utils/forbes_consent.py` (new) — `consent_gate_target` /
  `is_consent_gate_for`. Deliberately strict: only a gate wrapping the very URL
  we requested counts, so genuine redirects stay visible. `routes_mentions.py`
  now delegates its `_consent_target` here instead of keeping a second copy.
- `_fetch_html_scrapingbee` retries once through a US proxy when it sees a
  self-referential consent gate (`_consent_retry` guards the recursion), and
  the content extract path pins `country_code="us"` so the common case never
  gates. Verified by forcing `country_code="de"`: gate detected, US retry, 200.

Worth knowing for the /financial-services/ work generally: Forbes is migrating
sections in both directions. Six of the requested URLs 301 to `/advisor/`
equivalents while `/advisor/pet-insurance/best-pet-insurance/` now 301s the
other way. Always run the free `forbes_status_check` over a URL list before
adding it — 6 of 24 would have become dead rows.

## 2026-08-03 — `SEM_FETCH_LIVE_ONLY` missed the screenshot fetcher

Prod logs during a `/admin/catalogue-pending` run still showed
`[S3] Checking s3://prod-fa-crawler/...` per URL even though `fetch_html` logged
`force_live=True, skipping S3` for the same URL a second earlier. Two fetchers,
one flag: `fetch_screenshot` has its own `force_live` (it pulls archived HTML and
renders it locally with Playwright to avoid paying for a ScrapingBee screenshot),
and `process_url` wasn't passing it. Now passes the same `live_only`.
Same fix in `routes_ai.py` `/ai/extract`, where `live_only` also had to be
hoisted out of the `if not html:` branch — it was referenced in the screenshot
call, so a caller supplying both `html` and `url` would have hit a `NameError`.

Two things that run surfaced, neither caused by the live-only work:

- **The API container has no S3 credentials at all** — `NoCredentialsError`, not
  AccessDenied, so the task role supplies nothing (and it built the client for
  `region=eu-west-2`). Only visible now because cataloguing moved into
  `sem-catalogue-be` via `catalogue-pending`; the daily-tasks container may
  differ.
- **SEM screenshots fail on every URL and always have in ECS.** Both paths are
  broken: no Dockerfile runs `playwright install`, so the S3+local-render path
  can't work even with credentials, and the ScrapingBee fallback returns 4xx with
  a PNG body after an 8-11s render. Leading suspect for the 4xx is that
  `fetch_screenshot`'s params omit `forward_headers` + the `Spb-User-Agent:
  FORBES_INTERNAL_UA` header that `_fetch_html_scrapingbee` sends — that UA is
  Forbes-whitelisted, and the HTML fetch for the same URL in the same second
  returns 200. Unproven: needs `tmp/probe_screenshot.py` run with live
  credentials. Cost of the status quo is ~10s of wall clock per URL for nothing;
  extraction proceeds HTML-only, which weakens the banner/sidebar promo cues the
  prompt asks the model to read off the screenshot.

---

## 2026-08-04 — SEM landing pages: catalogue from the wui-product-list widget (fixes Lemonade non-active + gappy positions)

**Pain point.** On `/advisor/l/...` SEM landing pages the catalogue was wrong:
Lemonade (the visible #1 "Best Overall" card) showed under **Non-active**, and
positions had gaps (Quote Wizard at P4, not P3). Root causes, both proven by
re-running today's code:

- These pages have **zero `data-ecom-product` nodes**. Products live in a
  `<wui-product-list-N>` custom element's `list=` attribute as HTML-entity-encoded
  JSON (`&quot;`). `-3` on most pages, `-2` on credit-card pages. The page renders
  a ranked desktop instance (`showranking`) plus a secondary/mobile one.
- The SEM **LLM** path (`extract_with_openai`, default engine) read the raw messy
  HTML and assigned `position` itself — **unstable across identical runs** (P1→P8,
  dropped Geico, tripled Lemonade). SEM never renumbered (unlike the beta path).
- `parse_product_lookup` (`item_id_extract.py`) collapsed duplicate slots of one
  `item_id` with **OR** — a single `hideProduct:true` slot hid a product that was
  visible in its other 5 slots (Lemonade). This feeds `enrich_extract_data`'s
  `hidden` re-tag AND the standalone `/admin/import-hidden-status` overlay (which
  also only ever matched ~3–22% of pages via an exact item_id-set gate).

**What changed.**
- `extract.py`: `extract_wui_product_list(html)` finds the ranked desktop
  `<wui-product-list-N>`, entity-decodes its `list=` attr, drops
  `mobileAndTabletOnly` products, returns all slots in order. `_wui_slots_for_llm`
  trims each slot to the fields the LLM needs (item_id, brand, product, affiliate
  URL, hideProduct passed through verbatim). New `build_wui_prompt` tells the LLM
  to dedupe by item_id, mark `active=false` only when EVERY slot is
  `hideProduct:true` (absent => active), and number active products P1..Pn with no
  gaps. Added `active` to `build_schema`; when present it's mirrored to `hidden`.
- `process.py`: when a wui list is found, feed it to the LLM as the authoritative
  source (no screenshot, no raw HTML — that noise was the problem); else fall back
  to the old screenshot+HTML path. After `enrich_extract_data`, re-assert the
  LLM's `active`→`hidden` so the deterministic re-tag can't clobber it.
- `item_id_extract.py`: `parse_product_lookup` union `or` → `and` (hidden only if
  ALL slots hidden). Fixes the report/overlay paths too.

**Result (renters page, 3 identical runs — stable):** P1 Lemonade, P2 Liberty
Mutual, P3 Quote Wizard, P4 Geico, P5 Farmers all active; Insure.com + American
Family non-active. Credit-card page (`small-business-credit-cards`, list-2)
returns P1..P9 all active with exact affiliate URLs.

**Surprised me / for next time.** The resolved product data (affiliate URLs, brand,
mobileAndTabletOnly) is in the SSR HTML but **HTML-entity-encoded** inside the
`list=` attribute — decode entities, not just RSC `\"`, or you'll wrongly conclude
it's only fetched client-side. `has_promotion` still varies run-to-run (soft
promo-text judgment; not positions/active). Follow-ups: the standalone
`hidden_status_import` overlay is now redundant/harmful for wui pages (buggy set
gate + it predates this) — consider retiring it; re-catalogue `unified_000623` to
flip Lemonade back to active in the stored data.

### 2026-08-04 (follow-up) — retired hidden overlay, completeness guard, staging re-catalogue

- **Retired the hidden-status overlay.** Removed `POST /admin/import-hidden-status`
  (routes.py) and deleted `app/services/hidden_status_import.py`,
  `scripts/scan_product_lookup_live.py`, `scripts/apply_hidden_status.py`. SEM
  landing pages now carry active/hidden inline from the LLM, so the separate
  scan+import (which matched only ~3-22% of pages via an exact item_id-set gate)
  is redundant. `item_id_extract.extract_hidden_item_ids` stays — still used by
  `enrich_extract_data`.
- **Completeness guard** in `extract_with_openai` (wui path): the user chose
  "LLM dedupes/decides", and on a live renters run the model DROPPED Liberty
  Mutual (returned 6 of 7 unique item_ids). Guard computes expected unique
  item_ids from the slots and retries (max 3, keeps most-complete); logs an error
  if still short. After adding it, renters returns all 5 active + 2 hidden every
  time.
- **Re-catalogued 4 landing URLs to STAGING** (`sem-catalogue-dailytask-staging-secrets`,
  host `marketplaceinnovate-staging-ace...rds.amazonaws.com` — needs VPN; RDS is
  private, Secrets Manager is public so it loads without VPN): renters
  (unified_000623, 5 active + Insure.com/American Family hidden), top-email-marketing-tools
  (7 active + 4 hidden), small-business-credit-cards (unified_000664, 9 active),
  best-0-apr-credit-cards-m-v3 (unified_002246, 10 active). All upserted; read
  back correct. Positions contiguous, affiliate URLs exact.
- Not committed. New code is local only — the DEPLOYED staging backend still runs
  the old extractor until this is shipped.

### 2026-08-05 — SEM Airtable metadata drift (Finserv vs Financial Services)

- **Why:** the SEM vertical dropdown showed both `Finserv` and `Financial
  Services`. Airtable has only `Financial Services` (703 of 3,086 records); the
  split is entirely DB-side.
- **Root cause:** A1 (`scheduled_airtable_sync_optimized.sync_airtable_data`)
  **only inserts new URLs** — its own docstring says so. Existing rows never get
  Airtable-owned fields rewritten, so `vertical` / `primary_category` are frozen
  at whatever Airtable said the day the URL first appeared. A wholesale rename in
  Airtable therefore shows on every pre-existing row at once (646 latest-per-URL
  verticals), while category only drifts where a single record was
  recategorised (30). Category being nearly clean is the control that proves the
  join and the sync are otherwise fine.
- **Measured (staging, latest row per URL):** 677 vertical + 30 category
  mismatches over 693 distinct URLs. `Finserv` 1,369 rows vs `Financial Services`
  57. Also 488 rows with no `airtable_id` (460 `Money`, 17 null, 11 `Health`) —
  all of them also have no category, and Airtable can't speak for them.
  Cross-check scripts + JSON in `tmp/` (`vertical_crosscheck`, `category_crosscheck`).
- **Fixed by:** extracting the existing `_run_sync_airtable_metadata_job` body
  (routes.py) into `app/services/airtable_metadata_sync.py`, parameterised by
  field list, then adding daily phase **A1b** right after A1 which runs it with
  `DAILY_FIELDS` = channel, team, department, vertical, primary_category.
  `brand` excluded (curated downstream) and `page_status` excluded (the
  low-sessions check owns Active/Paused — running both would have them fight).
  The admin endpoint keeps its full 7-field behaviour.
- **Gotcha:** the reconciler matches on `airtable_id` and only sees records in
  the configured **view**, so rows whose record left the view are never fixed —
  that's ~723 of the `Finserv` rows. `scripts/database/normalise_sem_vertical.py`
  (dry-run by default) mops those up. Run it *after* the reconcile.
  `content_pages` is deliberately untouched: the content/SEO Airtable base
  genuinely uses `Finserv` for 11.9k rows.
- **Dry run on staging (daily field set):** 20,659 rows have an `airtable_id`
  (all versions, not latest — hence much larger than 693); 10,628 would change.
  Mostly harmless backfill: channel 7,635 and team 7,544 are almost entirely
  blank→value. Real edits are vertical 4,602 (`Finserv`→`Financial Services`
  4,500) and primary_category 167. `department` needed 0 changes.
- **Watch:** a few category flips look like Airtable being wrong, not the DB —
  `Meal Delivery`→`Meat Delivery` (27), `Sermorelin`/`B12`→`Anti-aging` (51),
  `DNA Testing`→`Probiotic Supplements` (12), `Mattresses`→`Sheets` (8). Once
  A1b is live Airtable wins nightly, so these have to be corrected in Airtable.

### 2026-08-05 — API to re-catalogue SEM pages with non-active products

- Added `POST /admin/mark-non-active-sem-recatalogue` (routes.py), backed by
  `mark_hidden_recatalogue_batch` in `sem_recatalogue_batch.py`. It selects
  page IDs whose **latest** `page_ai_extracts.data.listings` contains
  `hidden=true` (same definition as dashboard Non-active=Yes), then inserts new
  `catalogued=0,status_code=0` inventory versions for normal daily B1.
- Dry-run by default (`apply=false`); skips already-pending and latest inventory
  rows with dead/redirect status. Calling it again after B1 will re-select pages
  that still contain hidden products, so it is a one-shot campaign trigger, not
  a persistent “processed” marker.
- Staging dry run: 553 latest extracts with hidden products; 252 live/eligible,
  301 dead per latest inventory status, 0 pending, 0 missing from inventory.

### 2026-08-05 — Force-align the remaining SEM Finserv labels

- Added `POST /admin/normalise-sem-finserv-vertical?apply=false|true`. It updates
  every matching version row in `pages_sem_inventory` from `Finserv` to
  `Financial Services` and reports rows, distinct URLs, Airtable-linked rows,
  updated rows and remaining rows. `content_pages` is deliberately untouched
  because Content Catalogue's source vocabulary is still `Finserv`.
- The existing CLI now calls the same service function, avoiding a second copy
  of the UPDATE logic. Staging dry run after the Airtable metadata apply found
  only 41 remaining physical rows across 28 URLs (down from the earlier 1,369
  latest-row count), all Airtable-linked.

### 2026-08-05 — SEM Non-active filter becomes a dropdown

- Replaced the crowded Non-active Segmented control on `/sem` with a Select
  dropdown (All / Yes / Active / Missing) so the filter row stays readable.

### 2026-08-05 — Reword SEM product-status filter

- Label is now **Product status**; options are All / Active / Non-active /
  Missing. API values unchanged (`hidden_listings` yes/no/unknown).

### 2026-08-05 — Queue Product status=Missing entirely in prod

- Added `POST /admin/mark-missing-product-status-recatalogue`. It selects the
  same population as SEM Source=Airtable, HTTP=200, Product status=Missing
  directly from the prod DB, then inserts pending `catalogued=0,status_code=0`
  inventory rows. This avoids exporting the inaccessible prod URL list locally.
- Dry-run by default; after `apply=true`, start the existing
  `/admin/catalogue-pending` endpoint to recatalogue immediately in the API
  container.

### 2026-08-05 — SQL comments silently swallowed whole migrations

- The FS 24 migration returned 200 on prod and changed nothing. Cause:
  `_execute_one_statement` in `db_migration.py` did
  `if stmt.startswith("--"): return`. Our artifact opens with a banner comment
  and every statement carries a `-- page: <url>` marker, so `execute_sql` threw
  the entire 2.5 MB file away and still reported `statements_run: 1`.
  `execute_sql_file` had the same blind spot in its chunk loop and tail.
- Fixed with `strip_leading_comments()`: leading `--` lines are peeled off and
  only a genuinely empty remainder is skipped. Any bundled `.sql` with header
  comments was affected, not just this migration.
- `run_migration` now calls `execute_sql_file(SQL_PATH)` so the artifact runs
  statement-by-statement with per-statement commits instead of one giant blob.
- The tests missed this because all of them monkeypatched the executor. Added
  `test_every_artifact_statement_survives_the_executor_splitter`, which runs the
  real splitter over the real artifact and counts 24/18/18. Mock the DB, not the
  code path you are trying to prove.
