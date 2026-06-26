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
