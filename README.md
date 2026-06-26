# SEM Catalogue

Internal Forbes Advisor tool for cataloguing affiliate and content pages — tracking which products, brands, and CTAs appear on which pages, and extracting structured data from them for SEM/affiliate reporting.

---

## What it does

The catalogue has two main jobs:

1. **SEM inventory** — maintains a live record of landing pages (Forbes Advisor, Forbes Health, partner sites), the brands and products on each, session data from BigQuery, and Airtable metadata (team, channel, department). Powers the SEM team's page-level reporting.

2. **Content extraction** — runs an LLM-powered pipeline against Forbes content pages (listicles, comparison tables, etc.) to extract structured card data: product names, brands, affiliate links, CTAs, superlatives, widget types, and promotions. Results are versioned so you can compare snapshots over time.

---

## Architecture

```
sem-catalogue/
├── backend/          FastAPI + SQLAlchemy (Python)
│   └── app/
│       ├── ai/       Extraction pipelines (SEM + Content Beta)
│       ├── api/      Route handlers
│       ├── crawler/  Scraping + discovery
│       ├── models/   SQLAlchemy table definitions
│       └── services/ Business logic (Airtable sync, BigQuery, page groups)
├── frontend/         Next.js 15 + Ant Design 5 (TypeScript)
│   └── app/          App Router pages
└── bin/launch        Universal dev-environment launcher
```

**Backend** serves at `/sem-api` (dev: `localhost:8000`).  
**Frontend** is served under the `/catalogue` base path (dev: `localhost:3000`).

---

## Running locally

```bash
bin/launch
```

That's it. The script boots backend + frontend in parallel with colour-prefixed output; `Ctrl+C` stops both cleanly.

First time on a fresh checkout:

```bash
cd backend && pip install -r requirements.txt && cd ..
cd frontend && npm install && cd ..
bin/launch
```

Copy `backend/.env.example` → `backend/.env` and fill in DB credentials, OpenAI key, and ScrapingBee key before starting.

---

## AWS credential auto-refresh (S3 archive)

The extraction pipeline reads/writes the raw-HTML archive in S3 using short-lived
AWS SSO credentials. These expire (~1h), so a background script keeps
`backend/.env`'s `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`
fresh by re-minting them from the Windows-side `forbes` SSO profile every 50 minutes.

**PowerShell (run from anywhere — leave it running in its own window):**

```powershell
powershell -ExecutionPolicy Bypass -File "\\wsl.localhost\Ubuntu\home\marcusjohnson\projects\sem-catalogue\backend\scripts\aws\auto_refresh_aws_creds.ps1"
```

The `-ExecutionPolicy Bypass` avoids the "running scripts is disabled" error, and
the full `\\wsl.localhost\Ubuntu\...` UNC path means you don't have to `cd` into
the repo first — fire it from any PowerShell prompt. It writes the refreshed creds
straight into the WSL-side `backend/.env`.

Optional params:

```powershell
# custom profile / interval
powershell -ExecutionPolicy Bypass -File "\\wsl.localhost\Ubuntu\home\marcusjohnson\projects\sem-catalogue\backend\scripts\aws\auto_refresh_aws_creds.ps1" -Profile forbes -RefreshIntervalMinutes 50
```

**Bash (WSL/Linux) equivalent:**

```bash
backend/scripts/aws/auto_refresh_aws_creds.sh                  # run the loop
backend/scripts/aws/auto_refresh_aws_creds.sh --once           # single refresh, then exit
backend/scripts/aws/auto_refresh_aws_creds.sh --install-alias  # add an `s3creds` alias, then just run `s3creds`
```

Notes:
- First run (or after SSO expiry) opens a browser for SSO login.
- Requires the Windows AWS CLI v2 (`aws.exe`) — the bash script finds it on `PATH`
  or at `C:\Program Files\Amazon\AWSCLIV2\aws.exe`.
- The backend picks up rotated creds without a restart, so just keep this running
  alongside `bin/launch`.

---

## UI pages (route map)

All routes are served under the `/catalogue` base path. Pages fall into two
audiences: **consumer** surfaces (people who want the catalogued data) and
**admin** surfaces (people who run and review the cataloguing). The
**deterministic** engine is the primary cataloguing method; the older
LLM/beta and experiment surfaces still exist as routes but are no longer
linked from the nav.

### SEM side

| Path | Audience | What it shows |
|------|----------|--------------|
| `/catalogue` | consumer | Home / landing |
| `/catalogue/sem` | consumer | Main SEM page inventory — filterable table of all tracked pages with brand/product counts, sessions, Airtable metadata, page groups |
| `/catalogue/page/[page_id]` | consumer | Detail view for a single SEM page — AI extract data (listings, other promotions) with a history dropdown to compare snapshots |
| `/catalogue/reports/brand-coverage` | consumer | Which brands appear on which pages, with SEM activity dates and click data |
| `/catalogue/data-gaps` | admin | Pages missing brands, products, or AI extracts |

### Content — consumer (primary)

The deterministic-first surface for people who just want the catalogued data.
Decoupled from the admin workspace — these pages never link into admin tooling.

| Path | What it shows |
|------|--------------|
| `/catalogue/content` | **Catalogued content table** — browse/filter/sort/export the latest *deterministic* catalogue per page (URL, widget breakdown, card count, last-catalogued). Filters mirror `/sem` (search, vertical, category, page type, region, brand, product, component, sort) |
| `/catalogue/content/pages/[page_id]` | **Per-page report** — read-only metadata + grouped catalogued components for a single page. No admin tooling |

### Content — admin: deterministic workspace (active)

The primary admin surface — run and review deterministic cataloguing. Linked
from the nav as "Cataloguing workspace".

| Path | What it shows |
|------|--------------|
| `/catalogue/content/workspace-det` | Workspace dashboard — coverage by section, catalogue / re-catalogue / catalogue-remaining controls |
| `/catalogue/content/workspace-det/section` | Per-section (vertical) detail — sample URLs, per-row status, bulk actions |
| `/catalogue/content/workspace-det/run` | Single-page run view — per-card breakdown, Approve, Fix |
| `/catalogue/content/workspace-det/capabilities` | Capability / coverage map — what the deterministic engine handles per path |
| `/catalogue/content/workspace-det/components` | Component inventory across catalogued pages |
| `/catalogue/content/workspace-det/issues` | Issue bucket — components flagged for later fixing |
| `/catalogue/content/workspace-det/recheck` | Re-check approved pages and report drift |
| `/catalogue/content/deterministic` | Standalone deterministic single-URL catalogue page |

### Content — admin: LLM/beta (legacy, unlinked)

The original LLM extraction path. Still functional but no longer the primary
method; not surfaced in the nav.

| Path | What it shows |
|------|--------------|
| `/catalogue/content/todo` | To-do queue — pages awaiting cataloguing; "Catalogue" button fires the pipeline |
| `/catalogue/content/runs` | Detailed LLM run view — per-card breakdown, link signals, validation panel, re-catalogue |
| `/catalogue/content/batch` | Batch validate — vision-LLM validator across runs, aggregated issues |
| `/catalogue/content/progress` | Live progress for in-flight batch cataloguing jobs |
| `/catalogue/content/history` | Historical run list with filter/search |
| `/catalogue/content/review` | Review hub matrix — one row per (region, page_type, vertical): Pool / Catalogued / Validated / Reviewed counts |
| `/catalogue/content/review/[region]/[page_type]/[vertical]` | Per-path review workflow — pool URLs with stage chips and verdict recording |
| `/catalogue/content/prompts` | Prompt inspector — full resolved system prompt (BASE + path addendum) for any (page_type, vertical) |
| `/catalogue/content/paths` | Extraction path stats |
| `/catalogue/content/qa` | Dual-QA comparison view |
| `/catalogue/content/regression` | Regression checks across runs |
| `/catalogue/content/freshness` | Catalogue freshness / staleness view |
| `/catalogue/content/workspace` | Original (LLM) cataloguing workspace dashboard |
| `/catalogue/content/workspace/section` | LLM workspace — per-section detail |
| `/catalogue/content/workspace/run` | LLM workspace — single-page run view |
| `/catalogue/content/workspace/inventory` | LLM workspace — inventory pruning |
| `/catalogue/content/workspace/improve` | Self-heal / auto-improvement campaign view |

### Content — experiments (archived, unlinked)

| Path | What it shows |
|------|--------------|
| `/catalogue/content-vision` | Vision-model extraction experiment |
| `/catalogue/content-websearch` | Web-search extraction experiment |

### Content — legacy v1 (oldest pipeline, unlinked)

The original content catalogue, predating the current pipeline. Different backend
path (`/content-v1-api`), different tables — do not confuse with the primary
(formerly "beta") pipeline at `/content-api`.

| Path | What it shows |
|------|--------------|
| `/catalogue/content-v1` | Legacy content catalogue list |
| `/catalogue/content-v1/[page_id]` | Legacy per-page detail |
| `/catalogue/content-v1/nofollow-issues` | Legacy nofollow-link issues report |
| `/catalogue/content-v1/utils` | Legacy content utilities |
| `/catalogue/content-v1/utils/nofollow-issues` | Legacy nofollow utilities |

### Ops & admin

| Path | Audience | What it shows |
|------|----------|--------------|
| `/catalogue/daily-tasks` | admin | Automated daily task dashboard — crawler status, zero-brand pages, BigQuery gaps, kill switch |
| `/catalogue/task-logs` | admin | Logs from background task runs |
| `/catalogue/page-views` | admin | Internal page-view analytics (adoption tracking for this tool) |
| `/catalogue/admin` | admin | Admin panel — user management, DB queries, Airtable sync triggers |
| `/catalogue/admin/content-lab` | admin | Content Lab — prompt development sandbox |

---

## Extraction pipelines

### Beta pipeline (active)

The pipeline the team uses day-to-day. Entry point: `POST /content-api/todo/catalogue`.

**Flow:**
```
ScrapingBee fetch (with S3 archive fallback)
  → gather_product_contexts()     finds every data-ecom-product node
  → _promote_section_siblings()   promotes product cards sharing a table section
  → _synthesize_missing_table_rows() adds unmonetised rows missing data-ecom-product
  → sort by DOM index
  → _collapse_table_rows()        merges per-cell contexts into one row
  → LLM call (OpenAI)             returns one card per genuine product context
  → link injection                server injects image/name/button links from DOM
  → derived fields                is_monetised, cta_text, has_cta computed server-side
```

Key files:
- `backend/app/ai/extract_beta.py` — pipeline logic
- `backend/app/ai/extract_beta_prompts.py` — prompt routing (BASE + per-path addenda)
- `backend/app/api/routes_content_beta.py` — API routes + background task runner

### Legacy pipeline

Older approach, still powers `/catalogue/content-v1`. Entry point: `POST /content-v1-api/process`. Lives in `backend/app/ai/process_content.py`. **Do not confuse the two** — they don't share logic and don't stay in sync.

---

## Widget types

Cards extracted from a page are classified into widget types:

| Type | Description |
|------|-------------|
| `product_card` | Standard editorial product listing |
| `fpo` | Featured Partner Offer — paid placement |
| `carousel_card` | Card inside a swiper/carousel rail |
| `table_widget` | Row in a comparison table |
| `table_widget_mob` | Mobile render of a table row |
| `table_widget_desk` | Desktop render of a table row |
| `cta_builder` | Forbes CTA widget (Compare Plans, Get Quote, etc.) |
| `header_cta` | Forbes-internal "Get Matched" funnel banner |
| `sticky_header` | Sticky top-of-page CTA bar |

Mobile and desktop table renders of the same row are stored separately but deduplicated for user-facing counts (`_deduped_card_count`).

---

## Key database tables

| Table | Purpose |
|-------|---------|
| `pages_sem_inventory` | SEM page records (url, brands, products, sessions, Airtable fields) |
| `page_brands` | One row per brand per page |
| `page_products` | One row per product per page |
| `products` | Global product catalog keyed by `item_id` |
| `page_ai_extracts` | SEM AI extraction results (versioned JSON) |
| `content_pages` | Content catalogue page inventory |
| `content_page_extracts` | Legacy extraction results |
| `content_listings` | Legacy extraction card rows |
| `content_beta_runs` | Beta extraction runs — one row per run, cards stored as JSON |
| `content_beta_review_pool` | Curated review pool — URLs selected per (region, page_type, vertical) |
| `page_group_links` | Page group membership |
| `admin_users` | Email-based admin access control |

---

## Prompt routing

The extraction prompt is resolved per `(page_type, vertical)` path. The BASE prompt applies to everything; path-specific addenda are layered on top via `PATH_ADDENDA` in `extract_beta_prompts.py`.

Resolution order (most specific first):
1. `(page_type, vertical)` — exact match
2. `(page_type, "*")` — any vertical with this page type
3. `("*", vertical)` — any page type in this vertical
4. `("*", "*")` — base only

To inspect the resolved prompt for any path: `GET /content-api/prompts/extract?page_type=<...>&vertical=<...>`  
Or use the UI: `/catalogue/content/prompts`

---

## Deployment

CI/CD via GitHub Actions. `staging` branch auto-deploys on merge; `main` requires manual approval. See `CLAUDE.md` and the team's infra standards for the full checklist.

- Backend health check: `GET /sem-api/healthz`
- API docs (dev only): `http://localhost:8000/sem-api/docs`
