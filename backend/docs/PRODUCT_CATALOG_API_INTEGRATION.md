# Product Catalog API – Integration Opportunities

## Overview

The **Product Catalog API** (GraphQL) provides authoritative product data. The SEM Catalogue project already uses `productIdentifier` / `item_id` from HTML scraping. This document outlines how the API can enhance the project.

**API:** `https://product-catalog-api.staging.pcat.mktp-platform.com/graphql`  
**Auth:** `Authorization: <PROD_CAT>` (API key from env)

---

## Current Project State

| Component | What it does |
|-----------|---------------|
| `item_id_extract.py` | Extracts `productIdentifier` / `item_id` from HTML (data-ecom-product, wui-product-list) |
| `products` table | Stores item_id, product_name, brand_name, affiliate_url (from scraping) |
| `page_ai_extracts.data` | JSON with listings/other_promotions, each may have item_id |
| `GET /products/pages-by-item-id` | Returns product + pages that list it (from DB/extracts) |
| `query_pages()` | Filters by item_id, product_list, brand_list |

**Publisher mapping (Product Catalog ↔ SEM Catalogue):**
- Product Catalog: `forbes-health`, `forbes-advisor`, `expertise`, `dream-advisor`, `mnet-forbes-advisor`, `mnet-forbes-health`
- Our pages: forbes.com, forbeshealth.com, expertise.com, dreamadvisor.com (via partner_hub_mapping)

---

## Integration Opportunities

### 1. **Enrich Product Data in `/products/pages-by-item-id`**

**Current:** Returns product from local `products` table (often empty or stale).

**Enhancement:** When `item_id` is provided, call Product Catalog API to fetch:
- `displayTitle` (canonical product name)
- `brandName`, `internalBrandName`
- `urls` with `urlType: SEM` (affiliate URLs for SEM pages)
- `defaultRating`, `ratingOverrides`
- `lastUpdatedDate`

**Query:** `activeWeightLossProduct` (or other product-type queries) – product type depends on sub-vertical. The API has `active[ProductTypeName]Product` queries. For generic lookup, may need `activeProductsSearch(productIdentifier: "WTL2M0CA0")` if available.

**Benefit:** Page detail view and product lookup return authoritative data instead of scraped values.

---

### 2. **Backfill / Sync Products Table from Product Catalog**

**Current:** `products` table is populated from HTML scraping (backfill_products_catalog, backfill_item_ids).

**Enhancement:** Script or job that:
1. Collects all unique `item_id` from page_ai_extracts
2. For each, calls Product Catalog API (with appropriate `publisherIdentifier` if known)
3. Updates `products` with displayTitle, brandName, affiliate_url (from urls where urlType=SEM)

**Benefit:** Single source of truth for product metadata; reduces reliance on HTML scraping.

---

### 3. **Resolve item_id from Product Name (activeProductsSearch)**

**Current:** AI extracts sometimes have product_name but no item_id. Matching is done heuristically via `enrich_listings_with_item_ids`.

**Enhancement:** When we have `product_name` / `internalProductName` but no item_id:
- Call `activeProductsSearch(internalProductNameIncludesInsensitive: "Better Help", publisherIdentifier: "forbes-health")`
- Use returned `productIdentifier` to fill item_id

**Benefit:** Higher item_id coverage for listings that AI identified by name only.

---

### 4. **Publisher-Aware Product Fetch**

**Current:** We don't distinguish which publisher a page belongs to when fetching product data.

**Enhancement:** Map page URL → publisher (e.g. forbeshealth.com → `forbes-health`, expertise.com → `expertise`). When fetching product:
- Pass `publisherIdentifier` to get publisher-specific URLs and ratings
- Filter `urls` by `urlType: SEM` for SEM landing pages

**Benefit:** Correct affiliate URLs and ratings per publisher.

---

### 5. **Subverticals & Rating Types for UI**

**Queries:**
- `activeSubVerticals` – list of product categories (WeightLoss, etc.)
- `activeRatingTypes(subVerticalIdentifier: "WeightLoss", publisherIdentifier: "forbes-health")` – rating types for that category

**Use:** Filter/facet products by sub-vertical in admin UI; show rating type options when configuring product cards.

---

### 6. **Brand Search (activeBrandsSearch)**

**Use:** When validating or adding brands, search Product Catalog for `internalBrandNameIncludesInsensitive` to ensure we use canonical brand identifiers.

---

### 7. **SEM URL Filter**

Product Catalog `urls` include `urlType`: `GENERIC`, `SEM`, `GOOGLE_SEM`, `BING_SEM`, etc.

**Use:** When displaying or exporting affiliate URLs for SEM pages, prefer `urlType: SEM` or `GOOGLE_SEM` over `GENERIC`.

---

## Implementation Checklist

| Task | Effort | Priority |
|------|--------|----------|
| Add `PROD_CAT` to config, create `ProductCatalogClient` service | Low | High |
| Enrich `GET /products/pages-by-item-id` with Product Catalog data | Medium | High |
| Map page URL → publisherIdentifier for publisher-aware fetches | Low | Medium |
| Backfill script: sync products table from Product Catalog | Medium | Medium |
| Use activeProductsSearch when item_id missing but product_name present | Medium | Lower |
| Expose subverticals/rating types for admin UI | Low | Lower |

---

## API Details (from docs)

**Single product query:**
```graphql
query ActiveWeightLossProduct($productIdentifier: String!, $publisherIdentifier: String, $semAvailable: Boolean) {
  activeWeightLossProduct(productIdentifier: $productIdentifier, publisherIdentifier: $publisherIdentifier, semAvailable: $semAvailable) {
    productIdentifier
    displayTitle
    brandName
    urls { url urlType affiliate publisherIdentifier }
    defaultRating { numericalValue textValue rangeMax }
    lastUpdatedDate
  }
}
```

**Product search:**
```graphql
query ActiveProductsSearch {
  activeProductsSearch(publisherIdentifier: "forbes-health", internalProductNameIncludesInsensitive: "better", productIdentifier: "WTL2M0CA0", limit: 100) {
    name
    productIdentifier
    subVerticalIdentifier
    brandIdentifier
  }
}
```

**Note:** Product type (WeightLoss, etc.) varies. The API uses `active[ProductTypeName]Product`. For generic lookup by productIdentifier, check if `activeProductsSearch` with `productIdentifier` returns full product data, or if we need to determine product type first.
