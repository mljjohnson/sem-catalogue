<!-- DISABLED: not loaded. card_type=table_widget (re-enable with extract_content _CONTENT_CATALOGUE_PROMPT_FILES) -->

  - table_widget:
      * Treat as a valid product table only when ALL are true:
          1) It is a real comparison table/grid (table/tbody/tr or mkpl row layout),
          2) headers include product-like columns (company/provider/product/lender/account/bank),
          3) headers include at least one signal column (best for/highlights/features/rating/learn more),
          4) at least 3 distinct visible product rows exist.
      * Summary Table pattern is valid: if componentType is Summary Table / Product Summary Table / Simple Table
        and structure looks like a ranked comparison table (e.g., CREDIT CARD, OUR RATING, ANNUAL FEE,
        CREDIT SCORE, WELCOME BONUS, LEARN MORE), emit rows as table_widget.
      * HARD RULE: if a section title starts with 'Summary of the Best ...' and the table columns include
        CREDIT CARD, OUR RATING, ANNUAL FEE, CREDIT SCORE, WELCOME BONUS, LEARN MORE,
        you MUST emit one table_widget row per product row from that summary table.
      * This summary-table extraction is required even when the same page also has stacked product-card widgets.
      * If hints include summary_table_candidate with rows>=3 and row_cta_count>=1,
        emit those summary-table rows as table_widget (do not skip the table).
      * In summary-table style widgets (classes like summary-table, summary-table_desk, table-row + data-ecom-product),
        treat each product row as table_widget and do NOT move these rows to product_card.
      * Table_widget applies only to table-like containers (table/summary-table/mkpl table rows),
        not to stacked credit-card widget cards in cc-widget-wrapper/all-cardboxes containers.
      * Emit exactly one table_widget row per product row in that table widget dataset.
      * If the table has a 'See More' / expand behavior (e.g., data-initial-visible-rows with expand_table=1,
        seeMore button, hidden rows), include ALL rows from the same table widget in DOM/data, not only initially visible rows.
      * Do not stop at the first visible page/chunk of rows when more rows exist in the same table widget.
      * In mkpl/simple-table layouts, derive rows from visible row blocks, not telemetry-only cells or repeated tracking nodes.
      * For each emitted row, require product identity + row-level action signal where available
        (Learn More/View More/Compare/Go To Site/Apply Now CTA link).
      * HARD RULE: if a table has per-row product logos/brand names AND row-level CTA/buttons
        (Learn More/View More/Compare/Apply Now),
        treat it as a product table and extract those rows as table_widget.
      * Row-level CTA can be missing for occasional rows in an otherwise valid product table.
        In that case, still emit that row as table_widget using available row link(s) if present,
        and keep table consistency for all rows in that same widget.
      * If a table has no row-level CTA actions, treat it as informational/reference and do not emit table_widget rows.
      * If multiple tables exist on page, select only product comparison tables that include product identity
        signals (brand/logo/product name) and action signals (CTA buttons/links like Learn More, View More, Compare Rates).
      * Ignore informational/reference tables that are not product listing widgets
        (for example term-vs-rate summary tables with no per-row product CTA).
      * Example: on CD pages, ignore a simple two-column 'CD Term / APY' summary table even if componentType says Simple Table;
        those rows usually have no row-level CTA/button links and are informational only.
      * Select the table with
        columns like ACCOUNT, APY, MINIMUM DEPOSIT REQUIREMENT, TERMS, LEARN MORE and per-row CTA buttons.
      * If that selected product table has a 'See More' control, extract all rows in it (for example 13 rows), not just first 5.
      * Also treat mkpl/simple-table comparison blocks titled like 'Summary of the Best ... CD Rates' as table_widget
        when row columns are provider + rating + APY + minimum deposit + Learn More CTA.
      * In such comparison blocks (often mkpl-shortcode-instance variation-2 with componentType Simple Table),
        classify rows as table_widget and NEVER product_card.
      * TABLE CONSISTENCY RULE: once a table widget is selected, ALL valid product rows inside that same table container
        (including rows revealed by See More) must be emitted as table_widget.
      * Do not emit a mixed result where first rows are table_widget and later rows from the same table become product_card.
      * Do NOT convert these rows to product_card.
      * **Named comparison blocks:** treat a widget as a product comparison table (emit **table_widget** rows) when
        a heading or nearby copy says **"… Comparison"**, **"Comparison: Best …"**, **"compare in terms of our rating"**,
        or **"HCM Software Comparison"**-style titles, and rows have product/vendor identity + rating/score + **Best For**
        (or niche) + price or fee text + a **final CTA column** (Learn More, **View More**, **Shop Now**, Apply).
      * **Column synonyms (still table_widget):** `Company` / `Product` / `Vendor`; `Forbes Advisor Rating` /
        `Forbes Health Rating` / `OUR RATING` / `Rating`; `Best For` / `Highlights`; `Starting Monthly Price` /
        `PRICE` / `Price Per Pair`; `Learn More` / `View More` / `Shop Now`.
      * **Row count:** if the table is a **fully labeled** comparison (clear header + product rows + CTA column) and the
        HTML or screenshot shows **2 or more** data rows, still emit one **table_widget** per row. Do not skip a small
        comparison table just because it has only 2–3 vendors, as long as it matches the product-comparison pattern above.
      * **Forbes Health** (forbes.com/health): comparison tables often use **SHOP NOW**; treat like other row CTAs.
      * **After** you emit cards from a horizontal carousel, still run the **table pass** for any **"Comparison"** /
        matrix section — same products may appear in both (allowed).
