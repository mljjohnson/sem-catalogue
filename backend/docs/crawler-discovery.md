# Crawler Discovery — How Updated Pages Are Found

This doc covers the two external APIs we use to discover pages that have changed
and need recataloguing, plus the daily task that drives the whole process and the
REST endpoint we expose for ad-hoc URL lookups.

---

## Overview

We do not maintain a sitemap. Instead, two upstream systems tell us when content
has changed:

| Source | What it covers |
|---|---|
| **Crawler GraphQL API** | All Forbes-family sites — Forbes Health, Advisor (US/UK/CA/AU), Home, Betting, Expertise, Casino, USAT, etc. Tracks `lastModifiedDate` and stores archived HTML on S3. |
| **Partner Hubs API** | Partner-facing SEM hub sites (Vercel apps). Each hub exposes `/api/list-pages` with `publishedDate`/`lastModifiedDate`. |

Both sources feed a single daily task (`check_updated_urls.py`) that intersects
those URLs against our DB and queues any matches for recataloguing.

---

## 1. Crawler GraphQL API

**Endpoint (internal):**
```
POST http://sandbox-crawler-alb-567754458.us-east-1.elb.amazonaws.com/graphql
Authorization: <CRAWLER_API_TOKEN>   # raw token, no "Bearer" prefix
```

**Service class:** `backend/app/services/crawler_graphql.py` → `CrawlerGraphQLService`

### Key methods

| Method | Purpose |
|---|---|
| `get_updated_pages(date, site_name, post_type)` | Pages where `lastModifiedDate` starts with `date` (YYYY-MM-DD), for a single site. Paginates in batches of 100. |
| `get_all_updated_pages(target_date)` | Convenience wrapper — calls `get_updated_pages` for a single date, defaulting to yesterday. |
| `get_updated_pages_last_n_days(days)` | Loops over the last N calendar days (excluding today) and concatenates results. |
| `get_posts_by_url(site_name, url_contains, limit)` | Substring URL search — used to look up a single URL's metadata. |
| `get_url_last_updated(url, site_name)` | Combines `_infer_site_name_from_url` + `get_posts_by_url` to return crawl metadata for one URL. |
| `test_connection()` | Fires a minimal `postsConnection(first:1)` to verify the token works. |

### GraphQL schema (simplified)

```graphql
query GetPosts(
  $siteName: String,
  $postType: String,             # always "SEM"
  $postUrlContains: String,
  $lastModifiedPrefix: String,
  $first: Int!,
  $offset: Int!
) {
  postsConnection(
    condition: { siteName: $siteName, postType: $postType }
    first: $first, offset: $offset
    filter: {
      postUrl: { includesInsensitive: $postUrlContains }
      lastModifiedDate: { includesInsensitive: $lastModifiedPrefix }
    }
    orderBy: LAST_MODIFIED_DATE_DESC
  ) {
    nodes {
      postUrl
      publishedDate
      lastModifiedDate
      annotationsConnection { totalCount }
      crawlMetadatum { htmlPath crawlDate }
    }
  }
}
```

### Site names supported

```
health, advisor, home, usat, ca, au, it, india, de, uk,
betting, expertise, casino, rba, dream-advisor
```

`_infer_site_name_from_url()` maps URL domains automatically — e.g.
`forbes.com/advisor` → `advisor`, `forbes.com/health` → `health`.

### Full schema

#### Post (the core type)
```
postUrl:              String!          # full production URL
vertical:             String
siteName:             String           # health / advisor / uk / ca / au / etc.
postType:             String           # always "SEM" for us
postId:               String           # CMS post ID
postTitle:            String
postSlug:             String
prefix:               String
primaryCategory:      String
secondaryCategories:  String
toBeCrawled:          Boolean!
publishedDate:        String           # ISO 8601 original publish date
lastModifiedDate:     String           # ISO 8601 last edit date — our primary filter key
crawlMetadatum:       CrawlMetadatum   # S3 archive metadata
pageInsight:          PageInsight      # SEO / technical metadata
annotationsConnection(...)             # QA annotations
postLinksConnection(...)               # all links found on the page
revisionsConnection(...)               # edit history
postProductsConnection(...)            # products associated with the post
postAuthorsConnection(...)
```

#### CrawlMetadatum
```
htmlPath:      String!    # S3 key for archived HTML
crawlDate:     Datetime!  # when the crawler last archived the page
screenshot:    String     # S3 key for screenshot (if taken)
isStable:      Boolean!   # whether the crawl result is considered stable
mutationCount: Int        # DOM mutation count during crawl
```

#### PageInsight (SEO metadata)
```
titleTag:                  String
metaDescription:           String
canonicalUrl:              String
h1:                        String
headings:                  JSON
altTexts:                  JSON
publishedDate:             Datetime
lastModifiedDate:          Datetime
pageLoadTime:              Int
brokenLinksCount:          Int
accessibilityIssuesCount:  Int
```

#### PostLink (links on the page)
```
linkType:    LinkTypeEnum!   # INTERNAL | EXTERNAL
tidFound:    Boolean!        # whether a tracking ID was found
partnerName: String          # affiliate partner name if identified
isImageLink: Boolean
rel:         String          # rel attribute value
link:        Link            # the link object (url, statusCode, pingDate)
```

#### Annotation (QA flags)
```
severity:  String!
category:  String!
summary:   String!
details:   String!
element:   String!
errorCode: String!
```

#### Product
```
productName: String!
productUrl:  String!
```

#### Revision
```
revisionAuthor: String
revisionId:     BigInt
revisionDate:   Datetime
excerpt:        String
```

#### Special query
```
explorerAnnotationCsvExport(input: { siteName: String!, postType: String! })
  → { csv: String, filename: String }
```
Exports all annotations for a site as CSV.

### Lookup patterns

```graphql
# Single URL lookup (what we use in get_url_last_updated)
post(id: Int!): Post
postByPostUrl(postUrl: String!): Post

# Bulk filtered list (what we use in get_updated_pages)
postsConnection(
  condition: { siteName: "advisor", postType: "SEM" }
  filter: { lastModifiedDate: { includesInsensitive: "2025-06-01" } }
  first: 100, offset: 0
  orderBy: LAST_MODIFIED_DATE_DESC
): PostsConnection

# Link analysis — find all external affiliate links on a post
postLinksConnection(
  condition: { postId: 123 }
  filter: { linkType: { equalTo: EXTERNAL }, tidFound: { equalTo: true } }
): PostLinksConnection
```

---

## 2. Partner Hubs API

**16 Vercel-hosted partner hub apps** each expose:
```
GET https://<hub>.vercel.app/api/list-pages?access=<PARTNERS_HUB_ACCESS_TOKEN>
```

Some hubs use `/l/api/list-pages` as the path. The list is defined in
`backend/app/api/partner_hubs.py → PARTNER_HUB_ENDPOINTS`.

**Response shape:**
```json
{
  "pages": [
    {
      "url": "https://<hub-domain>/...",
      "publishedDate": "2025-01-15T00:00:00Z",
      "lastModifiedDate": "2025-06-01T10:30:00Z"
    }
  ]
}
```

After fetching, `convert_partner_hub_url_to_production()` maps hub URLs to their
canonical production equivalents (e.g. a Forbes Advisor CA hub URL → the real
`forbes.com/ca/advisor/...` URL). The production URL is what gets matched against
our DB.

### Date filtering

The synchronous fetcher (`partner_hubs_fetch.py`) supports two filter helpers:

- `filter_partner_pages_by_since(pages, since_date, date_field)` — keeps rows on
  or after a date.
- `filter_partner_pages_last_modified_on_crawler_days(pages, days, date_field)` —
  keeps rows whose date falls on one of the same N calendar days used by the
  crawler check (i.e. the last `days` days, **excluding today**). This prevents
  "today's updates" being counted twice on consecutive daily runs.

---

## 3. Daily task — `check_updated_urls.py`

**Location:** `backend/scripts/daily_tasks/check_updated_urls.py`

**Run command:**
```bash
cd backend && python -m scripts.daily_tasks.check_updated_urls
```

Defaults to a 7-day lookback window (`check_updated_urls(days=7)`).

### What it does, step by step

1. **Crawler sweep** — for each of the last `days` calendar days × each of the 15
   site names, calls `crawler_graphql_service.get_updated_pages()`. Collects all
   returned rows.

2. **Partner Hubs sweep** — fetches all 16 hubs with `since=<oldest day>`, then
   filters down to rows whose `lastModifiedDate` falls on the same crawler window
   (not today).

3. **Normalise & intersect** — both sets of URLs are passed through
   `normalize_url()` (strips trailing slashes, lowercases, strips query params
   except `?check=b`). Only URLs that exist in `pages_sem_inventory` with an
   `airtable_id` are acted on. The DB canonical URL string is used for inserts.

4. **Deduplicate sources** — a URL flagged by both crawler and Partner Hubs is
   counted once and labelled `source=both` in stats.

5. **Skip guards** — a URL is skipped (no new row inserted) if:
   - It was already catalogued today (`catalogued=1 AND DATE(last_seen)=today`)
   - It already has an uncatalogued row pending (any `catalogued=0` row for that
     URL)

6. **Mark for recataloguing** — for each qualifying URL, inserts a new row into
   `pages_sem_inventory` with `catalogued=0`, copying `page_id`, `canonical_url`,
   `primary_category`, `vertical`, `airtable_id`, and `page_status` from the
   most-recent existing row.

7. **Returns** a stats dict and prints a formatted summary to stdout.

### CMS variant URLs

URLs containing `?check=b` are the CMS (new_cms_url) variant of a page. They are
tracked separately in stats (`marked_cms_variant`) but processed identically.

---

## 4. Our own REST endpoint — `GET /crawler/url-info`

This is a convenience endpoint we expose for ad-hoc lookups (e.g. the UI can call
it to show when a page was last crawled).

**Base path:** `http://localhost:8000/sem-api` (dev) or the prod API base.

```
GET /sem-api/crawler/url-info
  ?url=https://www.forbes.com/advisor/insurance/...
  &site_name=advisor    # optional — auto-inferred from URL if omitted
```

**Response (200):**
```json
{
  "url": "https://www.forbes.com/advisor/...",
  "published_date": "2024-03-01T00:00:00",
  "last_modified_date": "2025-05-28T14:22:00",
  "crawl_date": "2025-05-28T15:00:00",
  "html_path": "www.forbes.com/advisor/.../index.html",
  "annotations_count": 3
}
```

**Error responses:**
- `503` — `CRAWLER_API_TOKEN` not configured
- `404` — URL not found in crawler

**Source file:** `backend/app/api/routes.py` → `crawler_url_info()`

---

## 5. Swagger / OpenAPI docs

FastAPI auto-generates interactive docs for all registered routes:

| Interface | URL |
|---|---|
| Swagger UI | `https://sem-backend-878144293804.europe-west1.run.app/sem-api/docs` |
| ReDoc | `https://sem-backend-878144293804.europe-west1.run.app/sem-api/redoc` |
| Raw OpenAPI JSON | `https://sem-backend-878144293804.europe-west1.run.app/sem-api/openapi.json` |

Locally (dev): swap the host for `http://localhost:8000`.

The `/crawler/url-info` endpoint appears under the default tag in Swagger. Partner
Hub routes are tagged `partner-hubs`.

> **Note:** The Crawler GraphQL endpoint itself (`sandbox-crawler-alb-...`) is an
> internal AWS ELB and does not expose its own Swagger/OpenAPI schema. The only
> published schema is the `postsConnection` query documented above.

---

## 6. Required environment variables

| Variable | Used by |
|---|---|
| `CRAWLER_API_TOKEN` | `CrawlerGraphQLService` — sent as raw `Authorization` header |
| `PARTNERS_HUB_ACCESS_TOKEN` | Partner Hubs fetch — appended as `?access=` query param |
