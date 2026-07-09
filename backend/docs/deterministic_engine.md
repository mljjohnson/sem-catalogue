# The deterministic extraction engine

How `extract_deterministic` turns a page's HTML into catalogue cards **without an
LLM**. This is the engine the "Catalogue" button and the daily/backfill runs use
when `engine="deterministic"`.

Source of truth: `backend/app/ai/extract_deterministic.py` (~2,500 lines). This
doc explains the model; the code has the per-case detail.

---

## 1. What it is

There are two content extractors that produce the **same** card shape:

| | LLM engine | Deterministic engine |
|---|---|---|
| Entry point | `extract_beta.extract_beta()` | `extract_deterministic.extract_deterministic()` |
| html → cards via | one OpenAI call | pure-Python heuristics |
| Cost / speed | tokens per page, seconds | no API cost, sub-second per page |
| `debug.engine` | `"llm"` | `"deterministic"` |

They are **parallel**, not layered. The deterministic engine deliberately reuses
the LLM engine's *component-gathering* machinery (`gather_product_contexts` and
its promote/synthesize/collapse/dedupe helpers, imported from `extract_beta`), so
both engines see an **identical set of widget contexts**. The only thing that
differs is the last step — **what turns a context into a card**:

```
extract_beta          contexts → ONE OpenAI call → cards
extract_deterministic contexts → pure-Python field derivation → cards
```

The premise: almost every card field is already backed by a deterministic signal
that `gather_product_contexts` stamped onto the context (DOM attributes, the data
layer, ancestor markup). In the LLM path the model mostly *transcribes* those
hints. The deterministic engine just transcribes them itself.

---

## 2. Where it runs in the request lifecycle

The engine is a leaf; it never touches the DB or the network itself. It's called
inside the shared extraction background task:

```
enqueue (pending row, source="queue")
  → dispatcher claims the row            (routes_content_beta.py: _dispatcher_loop)
    → _run_extraction_background(engine="deterministic")
        → forbes_status_check(url)       free pre-flight: 404 / 3xx short-circuit
        → fetch_html(url)                S3 archive first, ScrapingBee fallback
        → extract_deterministic(url, html)   ← THIS ENGINE (html → cards)
        → persist cards/contexts/debug onto the ContentBetaRun row
```

Engine selection is a one-line branch (`routes_content_beta.py:1908`): both
extractors share the same `(url, html, *, model_override, page_type, vertical)`
signature and return shape, so the call site is uniform. Everything around the
engine — fetch, status handling, persistence, the queue — is identical for both
engines. **If cataloguing is slow or failing, the cause is usually in that
surrounding machinery (fetch/status/DB), not in the pure-Python engine.**

`extract_deterministic()` itself is a thin async wrapper that offloads the
CPU-bound parse to a worker pool; `_extract_deterministic_sync()` is the real
body.

---

## 3. The core concept: contexts vs cards

- **Context** — one candidate widget found in the DOM, described by deterministic
  signals: its `data-ecom-product` identity (`item_id`, `item_name`, `item_brand`,
  `affiliation`), a `widget_type_hint` (classified from ancestor markup), a
  `html_snippet`, `link_signals` (anchors pre-split into image/name/button/phone/
  other by `_extract_link_signals`), and hints like `title_text_hint`,
  `star_rating`, `superlative_hint`, `fpo_label`.
- **Card** — the catalogued output row: `card_type`, `brand_name`,
  `product_name`, `network`, `star_rating`, `is_monetised`, `has_cta`/`cta_text`,
  `has_promotion`/`promotion_text`, `position`, the link objects, etc.

The engine's job is: **gather the contexts, then derive one card per context.**

---

## 4. The pipeline, in order

All of this is in `_extract_deterministic_sync()`.

**A. Gather the shared contexts**
- `gather_product_contexts(html)` — finds every `data-ecom-product` node,
  classifies its `widget_type_hint` from ancestor DOM, synthesises rows for
  HTML-only table rows. (Shared with the LLM engine.)

**B. Deterministic-only recovery / synthesis passes**
`gather_product_contexts` is tuned for the LLM pipeline and drops some real
components the deterministic catalogue is expected to keep. Rather than loosen
`gather` (which would change the LLM engine too), the deterministic engine
re-derives the dropped contexts from the same DOM, gated purely on markup. In
order, it:
- drops hidden-by-default widgets (`_drop_hidden_contexts` — geo/experiment
  widgets with `exp-hidden` / `display:none`);
- re-scopes per-row link signals for wrapper-nested div tables
  (`_rescope_table_link_signals`);
- recovers comparison-table rows whose only link is a same-page jump
  (`_recover_dropped_table_rows`);
- recovers header CTA banners (`_recover_header_cta`) and CTA-builder banners
  (`_synthesize_cta_builder_banners`);
- re-orders/keys table rows to the fullest render
  (`_order_table_rows_by_full_render`);
- promotes section siblings and synthesises missing table rows (shared helpers);
- recovers HTML-only, Ninja/footable, `fadv`/geo-widget iframe, and mkpl
  simple-table featured-partner tables that carry no `data-ecom-product`.

**C. Collapse / dedupe / normalize** (produces the final context list)
- sort by DOM index;
- `_collapse_table_rows` — collapse per-cell contexts of one table render into
  one row;
- drop the mobile render (`table_widget_mob`) — mobile+desktop dedup happens
  here, and again at count time;
- `_dedupe_table_row_contexts` — drop duplicate table rows by `item_id`;
- a set of mkpl-table normalizers/repairs (empty-name tables, "BEST FOR"
  superlative tables, transposed tables) that rebuild garbage rows from the DOM;
- re-tag FPOs the shared classifier misses (`featured-card`, `er-slide`
  carousels that are really FPOs).

**D. Derive one card per context**
- `cards = [_derive_card(ctx, i+1) for i, ctx in enumerate(contexts)]`. See §5.

**E. Inject links + recompute server-side fields** (§6). Byte-for-byte the same
logic as `extract_beta`, so the two engines differ **only** in how the non-link
fields were produced.

**F. Drop non-product rows** the DOM harvest swept in — nodes with no identity
(no brand/name) and no real monetisable link (blank table rows, lone "Source:"
citations, empty placeholder cards).

**G. Sort + renumber `position`** contiguously (1-based) within each `card_type`
family, in DOM order. The pre-derivation position is discarded.

If no contexts survive, the engine returns an empty-cards result with
`debug.note = "no data-ecom-product nodes found"`.

---

## 5. How a context becomes a card (`_derive_card` → `_derive_common`)

`_derive_card` dispatches on `widget_type_hint` to a per-component handler
(`product_card`, `fpo`/`credit_card_fpo`, `table_widget[_desk]`, `cta_builder`,
`carousel_card`; unknown → product_card). Today every handler calls the shared
`_derive_common`, which is where the real logic lives. The component handlers
exist as the place to hang **layout-specific fixes** without branching on the
vertical.

Field derivation in `_derive_common`:

| Card field | How it's derived |
|---|---|
| `card_type` | the context's `widget_type_hint` (DOM-derived) |
| `item_id`, `is_image_only`, `is_text_only`, `is_most_popular` | copied verbatim from the context |
| `star_rating` | DOM-extracted hint, copied |
| `product_name` | `title_text_hint` → `item_name` → visible heading → `item_id` (first non-empty). Leading rank numbers ("1 Brand") are stripped for ranked-widget listicles. |
| `brand_name` | `item_brand` **if** it's a real consumer brand (not an affiliate network, and not equal to `affiliation`); otherwise falls back to the full `product_name`. |
| `network` | affiliate-network lookup (`_network_label`) on `item_brand`, then `affiliation` |
| `superlative` | `superlative_hint` (FPO badge is injected later, in step E) |
| `has_cta` / `cta_text` | first pass: scan the snippet for a CTA verb (`_cta_from_snippet`). Overridden by the DOM button in step E. |
| `has_promotion` / `promotion_text` | conservative LTO/promo phrase scan of the snippet |

**Two brand subtleties worth knowing:**
- **Network vs brand.** Forbes stamps the click-routing partner (Rakuten, Impact,
  Credible, …) into `itemBrand`/`affiliation`. When the field is a known network,
  or when `itemBrand == affiliation`, it's treated as the *network*, not the
  consumer brand, and brand falls back to the visible name. Network names live in
  `_NETWORK_LOOKUP`.
- **Full name as the brand default.** For rows with no usable `item_brand` (banks,
  lenders, insurers, card issuers — the bulk of Forbes Advisor), the *whole*
  visible name is the brand ("Fairway Independent Mortgage", not "Fairway").
  A leading-token guess (`_infer_brand`) is only a last resort. This matches what
  the LLM defaults to, and is deliberately biased toward service brands.

---

## 6. Fields computed server-side (identical to the LLM engine)

After deriving cards, the engine injects the pre-split `link_signals` and
recomputes four fields so they can't drift from the DOM. **Do not** try to derive
these earlier or from the LLM:

- **links** — `image_link`, `name_link`, `button_links[]`, `phone_links[]`,
  `other_links[]` are injected from the context's `link_signals`. The extractor
  never invents URLs.
- **`is_monetised`** — true iff any of `image_link`, `name_link`, a
  `button_links[*]`, or a `phone_links[*]` is `link_type == "external"`.
  `other_links` is intentionally excluded (a lone citation link isn't monetisation).
- **`has_cta` / `cta_text`** — DOM wins: if there's a real button link with text,
  use it; else fall back to a phone link; else keep the snippet-derived value from
  §5.
- **`superlative` (FPO only)** — set to the Featured-Partner badge text
  (`fpo_label`), matched against `_FPO_TEXT_RE`.
- **`position`** — recomputed in step G, contiguous within each `card_type`.

---

## 7. Output shape

`_extract_deterministic_sync` returns the same dict as the LLM engine, so it slots
straight into the run row, validation, and the runs UI:

```python
{
  "url": url,
  "cards": [ ... ],            # one card per surviving context
  "other_promotions": [],
  "contexts": [ ... ],         # the final context list (post collapse/dedupe)
  "debug": {
    "engine": "deterministic",
    "contexts_sent": <int>,
    "duration_ms": <int>,
    "model": "deterministic-v1",
    "matched_path": {"page_type": ..., "vertical": ...},
  },
}
```

Note `cards_returned` shown in the UI is **deduped** (mobile+desktop table renders
collapse) — see the `_deduped_card_count` note in `routes_content_beta.py`.

---

## 8. Relationship to the LLM engine — and a warning

- Both engines **share** context gathering (`gather_product_contexts` +
  promote/synthesize/collapse/dedupe) and the **step-E** link injection + derived
  fields. Those are the same code.
- The **deterministic-only passes in §4B/§4C are NOT mirrored in `extract_beta`**,
  and the code says so explicitly in several places. The two engines are
  deliberately *not* kept in sync. A change to a deterministic recovery pass does
  not affect the LLM path, and vice-versa. If a rule must apply to both, it has to
  be made in the shared code (or duplicated on purpose).

---

## 9. Execution model (brief)

`extract_deterministic()` offloads `_extract_deterministic_sync` to a dedicated
`ThreadPoolExecutor` (`_DET_PARSE_POOL`, sized to cores − 1, overridable via
`CATALOGUE_DET_PARSE_WORKERS`) so a batch of parses can't block the event loop
that serves the dashboard/SSE. The parse is BeautifulSoup(lxml) + a lot of
pure-Python DOM traversal: CPU-bound, sub-second per page, no network, no OpenAI
key. Because the traversal is GIL-bound, per-process throughput is limited by a
single core regardless of the thread count — scale by running more processes, not
more threads.
