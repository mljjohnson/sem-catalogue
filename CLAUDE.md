# CLAUDE.md

Project-level instructions for Claude Code. Keep this file living — edit it
whenever you learn something a future Claude session would benefit from
knowing **before** it starts touching code.

Pair this file with `memory.md` (running log of decisions / context per
session) in the same directory.

---

## What this project is

**sem-catalogue** — a Forbes Advisor internal tool that catalogues content
pages (FPOs, product cards, tables, CTA blocks) for SEM / affiliate reporting.

Two main moving parts:

- **`backend/`** — FastAPI + SQLAlchemy. Entry point `backend/app/main.py`
  builds the `FastAPI` app and registers routers. ScrapingBee → LLM extraction
  pipeline lives in `backend/app/ai/`.
- **`frontend/`** — Next.js (App Router) + Ant Design + TypeScript. UI is
  served at `/catalogue/...` paths in production.

Auxiliary: `s3_scraper_service.py` (root) is a separate scraping service used
to archive raw HTML to S3 so we don't burn ScrapingBee credits re-fetching.

---

## Two extraction pipelines — know which one you're touching

There are **two parallel content-extraction code paths** and they don't share
logic. Confusing them wastes time:

| | Legacy | Beta (active) |
|---|---|---|
| **Backend entrypoint** | `backend/app/ai/process_content.py` → `process_content_url()` | `backend/app/ai/extract_beta.py` → `extract_beta()` |
| **API route** | `POST /content-v1-api/process` (in `routes_content.py`) | `POST /content-api/runs/extract`, `POST /content-api/todo/catalogue` (in `routes_content_beta.py`) |
| **Frontend page** | `/content-v1` (`frontend/app/content-v1/`) | `/content` (`frontend/app/content/`) |
| **DB tables** | `content_pages`, `content_page_extracts`, `content_listings` | `content_beta_runs` |
| **Status** | Older. Some rules still live here (e.g. `is_monetised = card_type in ("fpo", "credit_card_fpo")`). | Newer. The user works in this UI day-to-day. The "Catalogue" button on the To-Do view hits this path. |

**Default to editing the beta path** (now served at `/content`) unless the user
explicitly references `/content-v1` or `process_content`. If a behavioural rule needs to apply to both,
say so explicitly — they will not stay in sync automatically.

---

## Beta extraction flow — quick map

1. `POST /content-api/todo/catalogue` (in `routes_content_beta.py`)
   inserts one `ContentBetaRun` row per URL with `debug.status="pending"`,
   then schedules `_run_batch_extraction` as a FastAPI background task. Bounded
   parallelism via `_BATCH_SEMAPHORE` (process-wide cap, default 10).
2. For each URL: `_run_extraction_background` → `fetch_html` (ScrapingBee with
   S3 archive fallback) → `extract_beta(url, html, model)`.
3. `extract_beta` (in `extract_beta.py`):
   - `gather_product_contexts(html)` — finds every `data-ecom-product` node,
     synthesises rows for HTML-only table rows, classifies widget_type
     deterministically from ancestor DOM.
   - `_extract_link_signals(el)` — splits anchors into `image_link`,
     `name_link`, `button_links[]`, `other_links[]` server-side.
   - `_collapse_table_rows(contexts)` — collapses per-cell contexts within
     ONE table render into one row. **Does not** collapse mobile + desktop
     renders of the same table; that's done at count time, not here.
   - Sends one LLM call with all numbered contexts; LLM returns one card per
     context. Links are stripped from the schema and **injected
     deterministically** after the call.
   - After injection, computes derived fields server-side:
     - `is_monetised` — true iff any of `image_link`, `name_link`, or any
       `button_links[*]` has `link_type=="external"`. `other_links`
       intentionally excluded.
     - `has_cta` / `cta_text` — DOM wins when `button_links[0].text` is
       present (reliable for tables + CTA builder); otherwise LLM's value is
       kept (necessary for product cards where the CTA anchor often has
       neither `data-link-placement` nor a recognised CTA verb).
4. Frontend polls `GET /content-api/runs/by-ids` every 5s on the
   `/content/progress?ids=...` page.

---

## Things you'll trip over if you don't know them

- **If you mutate `content_beta_runs.cards`, resync the `debug.*` summaries.**
  The consumer `/pages` list, facets, and PID reports run entirely off the
  denormalised `debug` keys (`brands`, `products`, `networks`,
  `card_type_counts`, `product_pids`, `product_pids_by_component`) — never the
  cards blob. A writer that rewrites card fields without recomputing the
  matching summary leaves the UI offering filter values that match zero pages
  (this is exactly how "Citi Double Cash" ended up in the Brand dropdown: the
  brand cleaner rewrote `brand_name` but left `debug.brands` stale). See
  `scripts/database/refresh_brands.py` for the pattern: recompute via the real
  helpers in `routes_content_beta.py` and write cards + summary in ONE
  statement. The daily brand refresh also self-heals stale `debug.brands` on
  latest-per-URL runs.

- **`cards_returned` is deduped, not raw.** Mobile + desktop renders of the
  same Forbes table each emit a card, but the user-facing "X cards" badge
  collapses them via `_deduped_card_count()` in `routes_content_beta.py`.
  Raw count is preserved in `debug.cards_returned_raw`. The runs UI does the
  same dedup at render time in `cardsByType()` (in `runs/page.tsx`).

- **`is_monetised` is computed server-side, not by the LLM.** The system
  prompt tells the model to leave it at default; we override after link
  injection. Don't add LLM-side logic for this — it was unreliable.

- **`position` is recomputed server-side too.** After extraction `extract_beta`
  renumbers `position` contiguously (1-based) within each `card_type` family in
  DOM/sort order — the LLM's value is overwritten. Gappy positions (e.g. 1, 2,
  4, 5, 8) used to come from duplicate desktop table rows: Forbes sometimes
  renders the same row twice (two tables, or promoted product_card siblings),
  both survived into the cards array, and the UI's item_id dedup hid them,
  leaving holes. Fixed at two points: `_dedupe_table_row_contexts` drops dup
  table rows (by item_id) BEFORE the LLM call, then the server renumbers. Don't
  reintroduce LLM-trusted positions.

- **`cta_text` is DOM-first, LLM-fallback.** See flow step 3 above. If
  someone reports CTA text being wrong, check:
  1. Is `button_links` populated for that card? (`_extract_link_signals` may
     not have found a button anchor.) If yes → fix `_extract_link_signals`
     classification.
  2. If no → it's the LLM. Tighten the prompt at `_SYSTEM_PROMPT` in
     `extract_beta.py`.

- **The LLM never emits link URLs.** Schema strips them; server injects
  link_signals after the response. Saves tokens and prevents URL truncation.
  Don't try to "fix" missing URLs by adjusting the prompt.

- **FastAPI BackgroundTasks gotcha:** multiple `add_task(...)` calls run
  sequentially. The Catalogue endpoint works around this by scheduling ONE
  background task (`_run_batch_extraction`) that fans out internally with
  `asyncio.gather`.

- **JWT warning at startup is benign in dev.** `PyJWT not installed` log is
  from `backend/app/utils/user_auth.py`. Dev mode (`ENV=development`)
  short-circuits to a fake dev user before the JWT path. Only matters in prod
  if auth is via `id_token` cookie or `Authorization: Bearer` — and PyJWT is
  already in `backend/requirements.txt`.

---

## How to run things

```
bin/launch
```

That's the universal command — every project this user works on has a
`bin/launch` script that boots its dev environment, so the muscle-memory
is the same everywhere. For this repo it brings up backend + frontend
in parallel with prefixed output; Ctrl+C stops both cleanly. Edit the
`SERVICES` block in `bin/launch` when adding processes.

First time on a fresh checkout:

```
cd backend && pip install -r requirements.txt && cd ..
cd frontend && npm install && cd ..
bin/launch
```

Frontend talks to `process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api"`.

---

## Conventions

- **Python**: type hints encouraged; `from __future__ import annotations`
  used liberally. Async-first in `routes_content_beta.py`. SQLAlchemy
  sessions via `with get_session() as session:` context manager.
- **TypeScript**: strict mode on. Ant Design v5 components. App Router
  client components use `"use client"` and `import "@ant-design/v5-patch-for-react-19"`.
- **No emojis in code/files** unless the user explicitly asks.
- **Don't create docs (`*.md`) unless asked.** This file and `memory.md`
  are the exceptions because the user requested them.
- **Commits**: only when the user asks. Use HEREDOC for multiline messages.
  Co-Author trailer convention: see global guidance.

---

## When you finish a meaningful change

Append a dated note to `memory.md` describing:

- What changed (file + one-line summary)
- Why (the user's pain point, not just "refactor")
- Anything that surprised you or that future Claude should know

Keep entries short — bullet points, not essays. `memory.md` should remain
scannable, not be a wall of text.
