"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import Image from "next/image";
import { useRouter, useSearchParams } from "next/navigation";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  Pagination, ConfigProvider, Popover, Divider, Checkbox, Modal, Spin, Empty,
  Switch, message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import type { DefaultOptionType } from "antd/es/select";
import axios from "axios";
import { getApiBase } from "@/src/lib/api";
import {
  SearchOutlined, DownloadOutlined, IdcardOutlined, TableOutlined,
  SwapOutlined, StarOutlined, BuildOutlined, VerticalAlignTopOutlined,
  CreditCardOutlined, ClearOutlined, EyeOutlined, LinkOutlined,
  ExportOutlined, CopyOutlined,
} from "@ant-design/icons";

const { Text } = Typography;


// ─── types ────────────────────────────────────────────────────────────────────

type MatchedProduct = {
  brand_name: string | null;
  product_name: string | null;
  item_id: string | null;
  component: string | null;
};

type Page = {
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  page_type: string | null;
  team: string | null;
  channel: string | null;
  airtable_id: string | null;
  last_seen: string | null;
  status_code: number | null;
  sessions: number | null;
  /** True = indexable to Google; false = noindex; null = not checked */
  is_indexable: boolean | null;
  indexable_checked_at?: string | null;
  indexable_source?: string | null;
  run_id: number | null;
  run_at: string | null;
  cards_returned: number;
  card_type_counts: Record<string, number>;
  networks: string[];
  // Present only when a brand / product / product-ID filter is active: the
  // (capped) list of matching cards on this page, plus the uncapped total.
  matched_products?: MatchedProduct[];
  matched_products_total?: number;
  // Editorial mentions: latest completed mention run for this URL (null = none).
  mention_run_id?: number | null;
  mention_count?: number | null;
  // Present only when the "components + mentions" search scope is on AND the
  // brand/product filter matched editorial mentions on this page.
  matched_mentions?: MatchedMention[];
  matched_mentions_total?: number;
};

type MatchedMention = {
  kind: string | null;
  brand_name: string | null;
  product_name: string | null;
  count: number;
};

type Facets = {
  verticals: string[];
  primary_categories: string[];
  vertical_categories?: Record<string, string[]>;
  page_types: string[];
  networks: string[];
  brands?: string[];
  // Distinct brand names from the latest editorial-mention runs — offered in
  // the Brand dropdown (as a second option group) when the "also search
  // article mentions" toggle inside the dropdown is on.
  mention_brands?: string[];
};

type Region = "us" | "uk" | "ca" | "au" | "all";

type Filters = {
  search?: string;
  vertical: string[];
  primary_category: string[];
  page_type_exclude: string[];
  region: Region;
  component_filters: string[];
  brand_name: string[];
  product_search: string[];
  product_id?: string;
  network?: string;
  affiliate_search?: string;
  // "1" — brand/product search also matches editorial mentions ("components +
  // mentions" scope). Off/undefined = components only (the default).
  include_mentions?: string;
  /** Google indexability: yes | no | unknown | undefined (all) */
  is_indexable?: "yes" | "no" | "unknown";
  sort?: string;
  limit: number;
  offset: number;
};

const REGIONS: Region[] = ["us", "uk", "ca", "au", "all"];

// localStorage key for the facets seed cache. VERSIONED: bump the suffix
// whenever server-side facet data is repaired in bulk (stale copies would
// otherwise keep offering filter values that no longer match any page).
// v2: 2026-07 debug.brands resync — removed product names (e.g. "Citi
// Double Cash Card") that a brand-cleaning job had left in the brand facet.
const FACETS_CACHE_KEY = "cx_pages_facets_v2";

const DEFAULT_FILTERS: Filters = {
  vertical: [],
  primary_category: [],
  page_type_exclude: [],
  region: "all",
  component_filters: [],
  brand_name: [],
  product_search: [],
  sort: "recent",
  limit: 50,
  offset: 0,
};

const SORT_OPTIONS = [
  { label: "Recently catalogued", value: "recent" },
  { label: "Oldest catalogued", value: "run_at_asc" },
  { label: "Most cards", value: "cards_desc" },
  { label: "Fewest cards", value: "cards_asc" },
  { label: "Most components", value: "components_desc" },
  { label: "Fewest components", value: "components_asc" },
  { label: "Most sessions", value: "sessions_desc" },
  { label: "Fewest sessions", value: "sessions_asc" },
  { label: "URL (A–Z)", value: "url" },
  { label: "URL (Z–A)", value: "url_desc" },
];

/** Map Ant Design column sorter → API sort key. */
function sortKeyFromColumn(columnKey: string | number | undefined, order: "ascend" | "descend" | null | undefined): string | null {
  if (!columnKey || !order) return null;
  const key = String(columnKey);
  const desc = order === "descend";
  switch (key) {
    case "url":
      return desc ? "url_desc" : "url";
    case "page_type":
      return desc ? "page_type_desc" : "page_type";
    case "vertical":
      return desc ? "vertical_desc" : "vertical";
    case "primary_category":
      return desc ? "category_desc" : "category";
    case "widgets":
      return desc ? "components_desc" : "components_asc";
    case "networks":
      return desc ? "networks_desc" : "networks_asc";
    case "cards_returned":
      return desc ? "cards_desc" : "cards_asc";
    case "sessions":
      return desc ? "sessions_desc" : "sessions_asc";
    case "status_code":
      return desc ? "status_desc" : "status_asc";
    case "run_at":
      return desc ? "recent" : "run_at_asc";
    default:
      return null;
  }
}

const COLUMN_SORT_ORDER: Record<string, "ascend" | "descend"> = {
  url: "ascend",
  url_desc: "descend",
  page_type: "ascend",
  page_type_desc: "descend",
  vertical: "ascend",
  vertical_desc: "descend",
  category: "ascend",
  category_desc: "descend",
  components_asc: "ascend",
  components_desc: "descend",
  networks_asc: "ascend",
  networks_desc: "descend",
  cards_asc: "ascend",
  cards_desc: "descend",
  sessions_asc: "ascend",
  sessions_desc: "descend",
  status_asc: "ascend",
  status_desc: "descend",
  run_at_asc: "ascend",
  recent: "descend",
};

function columnSortOrder(filtersSort: string | undefined, ...apiKeys: string[]): "ascend" | "descend" | null {
  const s = filtersSort || "recent";
  for (const k of apiKeys) {
    if (s === k) return COLUMN_SORT_ORDER[k] ?? null;
  }
  return null;
}

// Country selector: flag PNGs (from flagcdn) + a globe for worldwide (default).
// Emoji regional-indicator flags don't render on Windows, so we use small PNGs
// served over HTTPS instead. `code` is the ISO country for flagcdn (UK → gb).
const REGION_BUTTONS: { value: Region; code: string; title: string }[] = [
  { value: "all", code: "", title: "Worldwide" },
  { value: "us", code: "us", title: "US" },
  { value: "uk", code: "gb", title: "UK" },
  { value: "ca", code: "ca", title: "Canada" },
  { value: "au", code: "au", title: "Australia" },
];

// ─── widget colour palette (kept in sync with /content/runs) ────────────

const WIDGET_LABELS: Record<string, { label: string; color: string; bg: string; border: string; icon: React.ReactNode }> = {
  product_card:    { label: "Product Card",   color: "#16a34a", bg: "#f0fdf4", border: "#bbf7d0", icon: <IdcardOutlined /> },
  table_widget:    { label: "Tables",         color: "#2563eb", bg: "#eff6ff", border: "#bfdbfe", icon: <TableOutlined /> },
  carousel_card:   { label: "Carousel",       color: "#7c3aed", bg: "#f5f3ff", border: "#ddd6fe", icon: <SwapOutlined /> },
  fpo:             { label: "FPO",            color: "#d97706", bg: "#fffbeb", border: "#fde68a", icon: <StarOutlined /> },
  credit_card_fpo: { label: "CC FPO",         color: "#ea580c", bg: "#fff7ed", border: "#fed7aa", icon: <CreditCardOutlined /> },
  sticky_header:   { label: "Sticky Header",  color: "#0f766e", bg: "#f0fdfa", border: "#99f6e4", icon: <VerticalAlignTopOutlined /> },
  cta_builder:     { label: "CTA Builder",    color: "#64748b", bg: "#f8fafc", border: "#e2e8f0", icon: <BuildOutlined /> },
};

const WIDGET_ORDER = ["product_card", "table_widget", "carousel_card", "fpo", "credit_card_fpo", "cta_builder", "sticky_header"];

// ─── component filter (positive multi-select) ────────────────────────────────
//
// Tokens mirror the backend _KNOWN_COMPONENTS map. This is a POSITIVE filter:
// tick a component to show only pages that contain it; brand/product/affiliate
// searches then scope to cards of the ticked component type(s).

const COMPONENT_OPTIONS = [
  { value: "has_product_card", label: "Product Card" },
  { value: "has_table_widget", label: "Tables" },
  { value: "has_carousel", label: "Carousel" },
  { value: "has_fpo", label: "FPO" },
  { value: "has_credit_card_fpo", label: "Credit Card FPO" },
  { value: "has_cta_builder", label: "CTA Builder" },
  { value: "has_sticky_header", label: "Sticky Header" },
];

const COMPONENT_LABELS: Record<string, string> = Object.fromEntries(
  COMPONENT_OPTIONS.map((o) => [o.value, o.label]),
);

function ComponentFilter({
  value, onChange,
}: { value: string[]; onChange: (v: string[]) => void }) {
  const [open, setOpen] = React.useState(false);
  const isActive = value.length > 0;
  const triggerLabel = value.length === 0 ? "Components: any" : `Components: ${value.length} selected`;

  const content = (
    <div style={{ minWidth: 210 }}>
      <div style={{ fontSize: 11, color: "#64748b", marginBottom: 8 }}>
        Tick a component to show only pages that contain it. Brand / product / affiliate
        searches then match only within the ticked components.
      </div>
      <Checkbox.Group
        value={value}
        onChange={(v) => onChange(v as string[])}
        style={{ display: "flex", flexDirection: "column", gap: 6 }}
      >
        {COMPONENT_OPTIONS.map((opt) => (
          <Checkbox key={opt.value} value={opt.value}>{opt.label}</Checkbox>
        ))}
      </Checkbox.Group>
      <Divider style={{ margin: "10px 0" }} />
      <Space size={6} style={{ width: "100%", justifyContent: "space-between" }}>
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange(COMPONENT_OPTIONS.map((o) => o.value))}>Select all</Button>
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange([])}>Clear</Button>
      </Space>
    </div>
  );

  return (
    <Popover content={content} trigger="click" open={open} onOpenChange={setOpen} placement="bottomLeft">
      <Button
        style={{
          width: "100%", textAlign: "left",
          borderColor: isActive ? "#6366f1" : undefined,
          color: isActive ? "#4338ca" : undefined,
        }}
      >
        {triggerLabel}
      </Button>
    </Popover>
  );
}

// ─── page type filter (negative / de-select via checkboxes) ──────────────────
//
// All page types start ticked; un-ticking a type HIDES pages of that type. The
// filter value carried around is the list of EXCLUDED types (page_type_exclude).

function PageTypeFilter({
  options, excluded, onChange,
}: { options: string[]; excluded: string[]; onChange: (excluded: string[]) => void }) {
  const [open, setOpen] = React.useState(false);
  const excludedSet = new Set(excluded);
  const checked = options.filter((o) => !excludedSet.has(o));
  const isActive = excluded.length > 0;
  const triggerLabel = excluded.length === 0 ? "Page type: all" : `Page type: −${excluded.length}`;

  const content = (
    <div style={{ minWidth: 200, maxHeight: 320, overflowY: "auto" }}>
      <div style={{ fontSize: 11, color: "#64748b", marginBottom: 8 }}>
        Un-tick a page type to hide it from the results.
      </div>
      <Checkbox.Group
        value={checked}
        onChange={(v) => {
          const keep = new Set(v as string[]);
          onChange(options.filter((o) => !keep.has(o)));
        }}
        style={{ display: "flex", flexDirection: "column", gap: 6 }}
      >
        {options.map((opt) => (
          <Checkbox key={opt} value={opt}>{opt}</Checkbox>
        ))}
      </Checkbox.Group>
      <Divider style={{ margin: "10px 0" }} />
      <Space size={6} style={{ width: "100%", justifyContent: "space-between" }}>
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange([])}>Select all</Button>
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange([...options])}>Clear</Button>
      </Space>
    </div>
  );

  return (
    <Popover content={content} trigger="click" open={open} onOpenChange={setOpen} placement="bottomLeft">
      <Button
        style={{
          width: "100%", textAlign: "left",
          borderColor: isActive ? "#6366f1" : undefined,
          color: isActive ? "#4338ca" : undefined,
        }}
      >
        {triggerLabel}
      </Button>
    </Popover>
  );
}

// ─── preview modal ───────────────────────────────────────────────────────────

type CardLink = { url?: string | null; link_type?: string | null } | null;
type DetailCard = {
  card_type?: string | null;
  brand_name?: string | null;
  product_name?: string | null;
  network?: string | null;
  is_monetised?: boolean | null;
  item_id?: string | null;
  image_link?: CardLink;
  name_link?: CardLink;
  button_links?: CardLink[];
  other_links?: CardLink[];
  phone_links?: CardLink[];
};
type PageDetail = {
  page_id: string;
  url: string;
  is_indexable?: boolean | null;
  indexable_checked_at?: string | null;
  indexable_source?: string | null;
  run: { id: number; run_at: string | null; cards_returned: number; cards: DetailCard[] } | null;
};

function uniqNonEmpty(values: (string | null | undefined)[]): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const v of values) {
    const s = (v || "").trim();
    if (s && !seen.has(s)) { seen.add(s); out.push(s); }
  }
  return out.sort((a, b) => a.localeCompare(b));
}

type ProductRow = DetailCard & { _type: string; _key: string };

function PreviewModal({
  pageId, url, open, onClose, returnQs,
}: { pageId: string | null; url: string | null; open: boolean; onClose: () => void; returnQs?: string }) {
  const [loading, setLoading] = React.useState(false);
  const [detail, setDetail] = React.useState<PageDetail | null>(null);

  React.useEffect(() => {
    if (!open || !pageId) return;
    let cancelled = false;
    setLoading(true);
    setDetail(null);
    // page_id is not unique (redirect-pinned ids collide across URLs), so
    // disambiguate on the exact URL we already know from the table row.
    const qs = url ? `?url=${encodeURIComponent(url)}` : "";
    axios.get(`${getApiBase()}/content-api/pages/${pageId}${qs}`)
      .then((r) => { if (!cancelled) setDetail(r.data); })
      .catch(() => { if (!cancelled) setDetail(null); })
      .finally(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
  }, [open, pageId, url]);

  const cards = detail?.run?.cards || [];

  // Per-component counts (table_widget mobile/desktop variants collapsed).
  const typeCounts: Record<string, number> = {};
  for (const c of cards) {
    let t = (c.card_type || "").trim();
    if (t.startsWith("table_widget")) t = "table_widget";
    if (t) typeCounts[t] = (typeCounts[t] || 0) + 1;
  }

  // One row per product. Duplicate table renders (mobile + desktop) collapse by
  // item_id so the list reads like the products on the page, not the markup.
  const rows: ProductRow[] = [];
  const seenTable = new Set<string>();
  for (const c of cards) {
    let t = (c.card_type || "").trim();
    if (t.startsWith("table_widget")) {
      const key = (c.item_id || `${c.brand_name}|${c.product_name}`).toLowerCase();
      if (seenTable.has(key)) continue;
      seenTable.add(key);
      t = "table_widget";
    }
    rows.push({ ...c, _type: t, _key: String(rows.length) });
  }

  const networks = uniqNonEmpty(cards.map((c) => c.network));
  const monetisedCount = cards.filter((c) => c.is_monetised).length;

  const productCols: ColumnsType<ProductRow> = [
    {
      title: "Component",
      dataIndex: "_type",
      width: 132,
      render: (t: string) => {
        const cfg = WIDGET_LABELS[t];
        return (
          <Tag style={{
            fontSize: 10, margin: 0, padding: "0 7px", lineHeight: "20px",
            background: cfg?.bg || "#f8fafc", borderColor: cfg?.border || "#e2e8f0",
            color: cfg?.color || "#475569",
            display: "inline-flex", alignItems: "center", gap: 4, fontWeight: 600,
          }}>
            {cfg?.icon} {cfg?.label || t}
          </Tag>
        );
      },
    },
    {
      title: "Brand",
      dataIndex: "brand_name",
      width: 120,
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12, fontWeight: 500 }}>{v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Product",
      dataIndex: "product_name",
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12 }}>{v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Product ID",
      dataIndex: "item_id",
      width: 150,
      render: (v: string | null) =>
        v ? <Text copyable={{ text: v }} style={{ fontSize: 11, fontFamily: "monospace", color: "#475569" }}>{v}</Text>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Network",
      dataIndex: "network",
      width: 92,
      render: (v: string | null) =>
        v ? <Tag style={{ fontSize: 10, margin: 0, color: "#1e40af", background: "#eff6ff", borderColor: "#bfdbfe" }}>{v}</Tag>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Monetised",
      dataIndex: "is_monetised",
      width: 86,
      align: "center",
      render: (v: boolean | null) =>
        v ? <Tag style={{ fontSize: 10, margin: 0, color: "#15803d", background: "#f0fdf4", borderColor: "#bbf7d0" }}>Yes</Tag>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
  ];

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={null}
      width={880}
      className="cx-scope"
      title={
        <Space direction="vertical" size={2}>
          <span style={{ fontSize: 14, fontWeight: 700 }}>Page preview</span>
          {detail && (
            <a href={detail.url} target="_blank" rel="noreferrer" style={{ fontSize: 12, fontWeight: 400, color: "#1d4ed8" }}>
              {urlLabel(detail.url)} <LinkOutlined style={{ fontSize: 10 }} />
            </a>
          )}
        </Space>
      }
    >
      {loading ? (
        <div style={{ padding: 40, textAlign: "center" }}><Spin /></div>
      ) : !detail || !detail.run ? (
        <Empty description="No catalogued data for this page" />
      ) : (
        <Space direction="vertical" size={16} style={{ width: "100%" }}>
          {/* Summary strip */}
          <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "center" }}>
            <div className="cx-mini">
              <span className="cx-mini__value">{detail.run.cards_returned}</span>
              <span className="cx-mini__label">Cards</span>
            </div>
            <div className="cx-mini">
              <span className="cx-mini__value">{rows.length}</span>
              <span className="cx-mini__label">Products</span>
            </div>
            <div className="cx-mini">
              <span className="cx-mini__value">{monetisedCount}</span>
              <span className="cx-mini__label">Monetised</span>
            </div>
            <div className="cx-mini">
              <span className="cx-mini__value">{networks.length}</span>
              <span className="cx-mini__label">Networks</span>
            </div>
            <Tooltip
              title={[
                detail.is_indexable == null
                  ? "Not checked yet"
                  : detail.is_indexable
                    ? "No Google noindex meta"
                    : "Google robots/googlebot noindex present",
                detail.indexable_source ? `source: ${detail.indexable_source}` : null,
                detail.indexable_checked_at
                  ? `checked: ${new Date(detail.indexable_checked_at).toLocaleDateString("en-GB", {
                      day: "2-digit",
                      month: "short",
                      year: "2-digit",
                    })}`
                  : null,
              ]
                .filter(Boolean)
                .join(" · ")}
            >
              <div className="cx-mini">
                <span
                  className="cx-mini__value"
                  style={{
                    color:
                      detail.is_indexable == null
                        ? "#94a3b8"
                        : detail.is_indexable
                          ? "#16a34a"
                          : "#dc2626",
                  }}
                >
                  {detail.is_indexable == null ? "—" : detail.is_indexable ? "Yes" : "No"}
                </span>
                <span className="cx-mini__label">Indexable</span>
              </div>
            </Tooltip>
            <div style={{ marginLeft: "auto", textAlign: "right" }}>
              {detail.run.run_at && (
                <div style={{ fontSize: 11, color: "#94a3b8" }}>
                  Catalogued {new Date(detail.run.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "numeric" })}
                </div>
              )}
              <Link href={`/content/pages/${detail.page_id}?url=${encodeURIComponent(detail.url)}${returnQs ? `&return=${encodeURIComponent(returnQs)}` : ""}`} style={{ fontSize: 12, color: "#1d4ed8", fontWeight: 600 }}>
                Open full report →
              </Link>
            </div>
          </div>

          {/* Components breakdown */}
          <div style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
            <span className="cx-field-label" style={{ marginBottom: 0, marginRight: 2 }}>Components</span>
            {WIDGET_ORDER.filter((t) => typeCounts[t]).map((t) => {
              const cfg = WIDGET_LABELS[t];
              return (
                <Tag key={t} style={{
                  fontSize: 11, margin: 0, padding: "0 8px", lineHeight: "20px",
                  background: cfg?.bg, borderColor: cfg?.border, color: cfg?.color,
                  display: "inline-flex", alignItems: "center", gap: 4, fontWeight: 600,
                }}>
                  {cfg?.icon} {cfg?.label || t}: {typeCounts[t]}
                </Tag>
              );
            })}
            {Object.keys(typeCounts).length === 0 && <Text type="secondary" style={{ fontSize: 12 }}>—</Text>}
            {networks.length > 0 && (
              <>
                <Divider type="vertical" style={{ height: 18, margin: "0 4px" }} />
                {networks.map((n) => (
                  <Tag key={n} style={{ fontSize: 11, margin: 0, color: "#1e40af", background: "#eff6ff", borderColor: "#bfdbfe" }}>{n}</Tag>
                ))}
              </>
            )}
          </div>

          {/* Product table */}
          <div className="cx-row-zebra" style={{ border: "1px solid #e6ebf2", borderRadius: 10, overflow: "hidden" }}>
            <Table<ProductRow>
              dataSource={rows}
              columns={productCols}
              rowKey={(r) => r._key}
              pagination={false}
              size="small"
              locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No products" /> }}
            />
          </div>
        </Space>
      )}
    </Modal>
  );
}

// ─── helpers ─────────────────────────────────────────────────────────────────

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    const host = u.hostname.replace(/^www\./, "");
    // On forbes.com the leading section segment (advisor, health, ...) is
    // redundant noise across every row — drop it and show only the rest.
    if (host === "forbes.com") {
      const rest = u.pathname.replace(/^\/[^/]+/, "");
      return rest || host;
    }
    return host + u.pathname;
  } catch { return url; }
}

// Domain logos (kept in sync with /sem). Small favicon-style marker in the URL
// cell so people scanning the table can spot which site a page belongs to.
const DOMAIN_LOGOS: Record<string, string> = {
  "carshieldplans.com": "/catalogue/logos/carshield-logo.png",
  "dollargeek.com": "/catalogue/logos/dollargeek-logo.png",
  "expertise.com": "/catalogue/logos/expertise-logo.png",
  "forbes.com": "/catalogue/logos/forbes-icon.png",
  "forbeshealth.com": "/catalogue/logos/health-logo.png",
  "gorenewalbyandersen.com": "/catalogue/logos/rewewal-by-andersen-logo.png",
  "usatoday.com": "/catalogue/logos/usat-logo.png",
};

function getLogoForUrl(url: string): string | null {
  try {
    const u = new URL(url);
    const hostname = u.hostname.replace(/^www\./, "");
    if (hostname === "forbeshealth.com" || u.pathname.startsWith("/health/")) {
      return DOMAIN_LOGOS["forbeshealth.com"];
    }
    return DOMAIN_LOGOS[hostname] || null;
  } catch {
    return null;
  }
}

// Shared serialisation of the card/page filters (everything except paging/sort).
function filterParams(filters: Filters): URLSearchParams {
  const usp = new URLSearchParams();
  if (filters.search) usp.set("search", filters.search);
  if (filters.vertical.length) usp.set("vertical", filters.vertical.join(","));
  if (filters.primary_category.length) usp.set("primary_category", filters.primary_category.join(","));
  if (filters.page_type_exclude.length) usp.set("page_type_exclude", filters.page_type_exclude.join(","));
  if (filters.region) usp.set("region", filters.region);
  if (filters.brand_name.length) usp.set("brand_name", filters.brand_name.join(","));
  if (filters.product_search.length) usp.set("product_search", filters.product_search.join(","));
  if (filters.product_id) usp.set("product_id", filters.product_id);
  if (filters.network) usp.set("network", filters.network);
  if (filters.affiliate_search) usp.set("affiliate_search", filters.affiliate_search);
  if (filters.include_mentions) usp.set("include_mentions", filters.include_mentions);
  if (filters.component_filters.length) usp.set("component_filters", filters.component_filters.join(","));
  if (filters.is_indexable) usp.set("is_indexable", filters.is_indexable);
  return usp;
}

function buildQS(filters: Filters): string {
  const usp = filterParams(filters);
  if (filters.sort) usp.set("sort", filters.sort);
  usp.set("limit", String(filters.limit));
  usp.set("offset", String(filters.offset));
  return usp.toString();
}

function buildExportUrl(filters: Filters, detail: "pages" | "cards" = "pages"): string {
  const usp = filterParams(filters);
  // Default is pages (one row per filtered page). Cards = one row per product card.
  if (detail !== "pages") usp.set("detail", detail);
  return `${getApiBase()}/content-api/pages/export.csv?${usp.toString()}`;
}

function buildUrlsUrl(filters: Filters): string {
  const usp = filterParams(filters);
  if (filters.sort) usp.set("sort", filters.sort);
  return `${getApiBase()}/content-api/pages/urls?${usp.toString()}`;
}

// Browser-URL serialisation: same param names as the API, but defaults are
// omitted so the address bar stays clean. Round-trips through parseFilters so a
// back-navigation restores exactly what the user had selected.
const FILTER_URL_KEYS = [
  "search", "vertical", "primary_category", "page_type_exclude", "region",
  "brand_name", "product_search", "product_id", "network", "affiliate_search",
  "include_mentions", "component_filters", "is_indexable", "sort", "limit", "offset",
];

function buildBrowserQS(filters: Filters): string {
  const usp = filterParams(filters);
  // filterParams always sets region; drop it when it's the default.
  if (filters.region === "all") usp.delete("region");
  if (filters.sort && filters.sort !== "recent") usp.set("sort", filters.sort);
  if (filters.limit !== 50) usp.set("limit", String(filters.limit));
  if (filters.offset) usp.set("offset", String(filters.offset));
  return usp.toString();
}

function csvParam(sp: URLSearchParams, key: string): string[] {
  const v = sp.get(key);
  return v ? v.split(",").map((s) => s.trim()).filter(Boolean) : [];
}

// Punctuation/spacing-insensitive dropdown search: typing "us bank" must find
// "U.S. Bank" (both fold to "usbank"). Search-time only — the value sent to the
// API stays the exact stored string. Mirrors _fold_searchable in
// routes_content_beta.py (which does the same for the product typeahead).
function foldName(s: string): string {
  return s.toLowerCase().replace(/[^a-z0-9]+/g, "");
}

// primary_category values arrive in varying slash shapes ("/banking/",
// "banking/cds"); compare on the bare form when deriving/deduping parents.
function bareCategory(s: string): string {
  return s.replace(/^\/+|\/+$/g, "");
}

function parseFilters(sp: URLSearchParams): Filters {
  const region = (sp.get("region") || "all") as Region;
  const limit = parseInt(sp.get("limit") || "", 10);
  const offset = parseInt(sp.get("offset") || "", 10);
  const idxRaw = (sp.get("is_indexable") || "").toLowerCase();
  const is_indexable =
    idxRaw === "yes" || idxRaw === "no" || idxRaw === "unknown"
      ? (idxRaw as "yes" | "no" | "unknown")
      : undefined;
  return {
    search: sp.get("search") || undefined,
    vertical: csvParam(sp, "vertical"),
    primary_category: csvParam(sp, "primary_category"),
    page_type_exclude: csvParam(sp, "page_type_exclude"),
    region: REGIONS.includes(region) ? region : "all",
    component_filters: csvParam(sp, "component_filters"),
    brand_name: csvParam(sp, "brand_name"),
    product_search: csvParam(sp, "product_search"),
    product_id: sp.get("product_id") || undefined,
    network: sp.get("network") || undefined,
    affiliate_search: sp.get("affiliate_search") || undefined,
    include_mentions: sp.get("include_mentions") || undefined,
    is_indexable,
    sort: sp.get("sort") || "recent",
    limit: Number.isFinite(limit) && limit > 0 ? limit : 50,
    offset: Number.isFinite(offset) && offset >= 0 ? offset : 0,
  };
}

// Coerce a saved-preferences blob (arbitrary JSON) back into a valid Filters.
function normalizeSavedFilters(raw: unknown): Filters {
  const r = (raw || {}) as Record<string, unknown>;
  const arr = (v: unknown): string[] => Array.isArray(v) ? v.filter((x) => typeof x === "string") : [];
  const str = (v: unknown): string | undefined => (typeof v === "string" && v ? v : undefined);
  // brand_name was a single free-text string before it became a multi-select;
  // coerce old saved defaults into the array shape instead of dropping them.
  const strOrArr = (v: unknown): string[] =>
    Array.isArray(v) ? v.filter((x) => typeof x === "string")
      : typeof v === "string" && v ? [v] : [];
  const region = r.region as Region;
  return {
    search: str(r.search),
    vertical: arr(r.vertical),
    primary_category: arr(r.primary_category),
    page_type_exclude: arr(r.page_type_exclude),
    region: REGIONS.includes(region) ? region : "all",
    component_filters: arr(r.component_filters),
    brand_name: strOrArr(r.brand_name),
    product_search: arr(r.product_search),
    product_id: str(r.product_id),
    network: str(r.network),
    affiliate_search: str(r.affiliate_search),
    include_mentions: str(r.include_mentions),
    is_indexable: (() => {
      const v = str(r.is_indexable);
      return v === "yes" || v === "no" || v === "unknown" ? v : undefined;
    })(),
    sort: str(r.sort) || "recent",
    limit: typeof r.limit === "number" && r.limit > 0 ? r.limit : 50,
    offset: 0,
  };
}

function authConfig() {
  const token = typeof window !== "undefined" ? window.localStorage.getItem("auth_token") : null;
  return {
    withCredentials: true,
    headers: token ? { Authorization: `Bearer ${token}` } : {},
  } as const;
}

type Me = { email: string | null; name: string | null; authorized: boolean; is_admin: boolean };

// ─── main page ───────────────────────────────────────────────────────────────

export default function ContentBetaPagesPage() {
  // useSearchParams requires a Suspense boundary or the production build de-opts
  // to client-side rendering / errors out.
  return (
    <React.Suspense fallback={null}>
      <ContentBetaPagesInner />
    </React.Suspense>
  );
}

function ContentBetaPagesInner() {
  const router = useRouter();
  const searchParams = useSearchParams();
  // Hook-based message API: the static `message.*` can't read theme/context and
  // logs a warning under React 19 + AntD v5. contextHolder is rendered below.
  const [messageApi, contextHolder] = message.useMessage();

  // Seed filter state from the URL once, so a back-navigation from a page report
  // restores every selected filter (persistence). useState initializer runs once.
  const [filters, setFilters] = React.useState<Filters>(() => parseFilters(searchParams));
  // Whether the initial load carried any filters in the URL — decides whether we
  // may auto-apply the user's saved default filters (we don't override a shared
  // link that already encodes filters).
  const hadUrlFiltersRef = React.useRef<boolean>(
    FILTER_URL_KEYS.some((k) => searchParams.has(k)),
  );

  const [pages, setPages] = React.useState<Page[]>([]);
  const [total, setTotal] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  const [me, setMe] = React.useState<Me | null>(null);
  const [savedDefault, setSavedDefault] = React.useState<Filters | null>(null);
  const [savingDefault, setSavingDefault] = React.useState(false);
  const [copying, setCopying] = React.useState(false);
  // Filter facets (verticals / categories / page types / networks) come from
  // /pages/facets. They barely change, so seed the dropdowns instantly from the
  // last-cached copy (localStorage) to avoid the empty-flash on every load, then
  // refresh from the API in the background. Frontend-only — no backend change.
  // Key is versioned: bump it when the server-side facet data has been repaired
  // (e.g. the 2026-07 debug.brands resync that removed product names from the
  // brand facet) so every existing browser discards its pre-repair copy instead
  // of showing stale values until the slow background refresh lands.
  const [facets, setFacets] = React.useState<Facets>(() => {
    if (typeof window !== "undefined") {
      try {
        const cached = window.localStorage.getItem(FACETS_CACHE_KEY);
        if (cached) return JSON.parse(cached) as Facets;
      } catch { /* ignore malformed cache */ }
    }
    return { verticals: [], primary_categories: [], page_types: [], networks: [] };
  });
  // Bumped on "Clear filters" to remount the uncontrolled search inputs so their
  // text actually clears along with the filter state.
  const [resetKey, setResetKey] = React.useState(0);
  // Per-page preview modal (fetches /pages/{id} on open).
  const [preview, setPreview] = React.useState<{ pageId: string; url: string } | null>(null);

  const setFilter = React.useCallback((patch: Partial<Filters>) => {
    setFilters((f) => ({ ...f, ...patch, offset: patch.offset !== undefined ? patch.offset : 0 }));
  }, []);

  const clearFilters = React.useCallback(() => {
    setFilters((f) => ({ ...DEFAULT_FILTERS, limit: f.limit }));
    setResetKey((k) => k + 1);
  }, []);

  // Keep the browser URL in sync with the filters so back/forward + refresh
  // preserve them, and page-report deep links round-trip.
  React.useEffect(() => {
    const qs = buildBrowserQS(filters);
    const current = window.location.search.replace(/^\?/, "");
    if (current !== qs) {
      router.replace(qs ? `/content?${qs}` : "/content", { scroll: false });
    }
  }, [filters, router]);

  // Identify the current user (so we know who's using the tool) and load their
  // saved default filters. Auto-apply the defaults only on a cold load (no URL
  // filters), and only once.
  const prefsAppliedRef = React.useRef(false);
  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const [meRes, prefRes] = await Promise.all([
          axios.get(`${getApiBase()}/admin/me`, authConfig()).catch(() => null),
          axios.get(`${getApiBase()}/me/preferences`, authConfig()).catch(() => null),
        ]);
        if (cancelled) return;
        if (meRes) setMe(meRes.data as Me);
        const df = prefRes?.data?.preferences?.default_filters;
        if (df) {
          const norm = normalizeSavedFilters(df);
          setSavedDefault(norm);
          if (!hadUrlFiltersRef.current && !prefsAppliedRef.current) {
            prefsAppliedRef.current = true;
            setFilters((f) => ({ ...norm, limit: f.limit }));
            setResetKey((k) => k + 1);
          }
        }
      } catch { /* non-fatal: tool still works without prefs */ }
    })();
    return () => { cancelled = true; };
  }, []);

  const saveDefaults = React.useCallback(async () => {
    setSavingDefault(true);
    try {
      const df: Filters = { ...filters, offset: 0 };
      await axios.put(`${getApiBase()}/me/preferences`, { preferences: { default_filters: df } }, authConfig());
      setSavedDefault(df);
      messageApi.success("Saved as your default filters");
    } catch {
      messageApi.error("Couldn't save default filters");
    } finally {
      setSavingDefault(false);
    }
  }, [filters]);

  const copyUrls = React.useCallback(async () => {
    setCopying(true);
    try {
      const res = await axios.get(buildUrlsUrl(filters));
      const urls: string[] = res.data?.urls || [];
      await navigator.clipboard.writeText(urls.join("\n"));
      messageApi.success(`Copied ${urls.length} URL${urls.length === 1 ? "" : "s"} to clipboard`);
    } catch {
      messageApi.error("Couldn't copy URLs");
    } finally {
      setCopying(false);
    }
  }, [filters]);

  const activeFilterCount =
    (filters.search ? 1 : 0) +
    (filters.vertical.length ? 1 : 0) +
    (filters.primary_category.length ? 1 : 0) +
    (filters.page_type_exclude.length ? 1 : 0) +
    (filters.region !== "all" ? 1 : 0) +
    (filters.brand_name.length ? 1 : 0) +
    (filters.product_search.length ? 1 : 0) +
    (filters.product_id ? 1 : 0) +
    (filters.network ? 1 : 0) +
    (filters.affiliate_search ? 1 : 0) +
    (filters.component_filters.length ? 1 : 0) +
    (filters.is_indexable ? 1 : 0);

  // Removable chips summarising what's currently filtered.
  const REGION_LABELS: Record<Region, string> = {
    us: "US", uk: "UK", ca: "Canada", au: "Australia", all: "Worldwide",
  };
  const activeChips: { key: string; label: string; onClose: () => void }[] = [];
  if (filters.search) activeChips.push({ key: "search", label: `URL: ${filters.search}`, onClose: () => { setFilter({ search: undefined }); setResetKey((k) => k + 1); } });
  if (filters.vertical.length) activeChips.push({ key: "vertical", label: `Vertical: ${filters.vertical.join(", ")}`, onClose: () => setFilter({ vertical: [] }) });
  if (filters.primary_category.length) activeChips.push({ key: "primary_category", label: `Category: ${filters.primary_category.join(", ")}`, onClose: () => setFilter({ primary_category: [] }) });
  if (filters.page_type_exclude.length) activeChips.push({ key: "page_type_exclude", label: `Page type ≠ ${filters.page_type_exclude.join(", ")}`, onClose: () => setFilter({ page_type_exclude: [] }) });
  if (filters.region !== "all") activeChips.push({ key: "region", label: `Region: ${REGION_LABELS[filters.region]}`, onClose: () => setFilter({ region: "all" }) });
  if (filters.brand_name.length) activeChips.push({ key: "brand_name", label: `Brand: ${filters.brand_name.join(", ")}`, onClose: () => setFilter({ brand_name: [] }) });
  if (filters.product_search.length) activeChips.push({ key: "product_search", label: `Product: ${filters.product_search.join(", ")}`, onClose: () => setFilter({ product_search: [] }) });
  if (filters.product_id) activeChips.push({ key: "product_id", label: `Product ID: ${filters.product_id}`, onClose: () => { setFilter({ product_id: undefined }); setResetKey((k) => k + 1); } });
  if (filters.network) activeChips.push({ key: "network", label: `Network: ${filters.network}`, onClose: () => setFilter({ network: undefined }) });
  if (filters.affiliate_search) activeChips.push({ key: "affiliate_search", label: `Affiliate link: ${filters.affiliate_search}`, onClose: () => { setFilter({ affiliate_search: undefined }); setResetKey((k) => k + 1); } });
  if (filters.include_mentions && (filters.brand_name.length || filters.product_search.length)) activeChips.push({ key: "include_mentions", label: "Searching components + article mentions", onClose: () => setFilter({ include_mentions: undefined }) });
  if (filters.component_filters.length) {
    const names = filters.component_filters.map((t) => COMPONENT_LABELS[t] || t).join(", ");
    activeChips.push({ key: "component_filters", label: `Components: ${names}`, onClose: () => setFilter({ component_filters: [] }) });
  }
  if (filters.is_indexable) {
    const label =
      filters.is_indexable === "yes"
        ? "Indexable: Yes"
        : filters.is_indexable === "no"
          ? "Indexable: No"
          : "Indexable: Unknown";
    activeChips.push({
      key: "is_indexable",
      label,
      onClose: () => setFilter({ is_indexable: undefined }),
    });
  }

  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      try {
        const res = await axios.get(`${getApiBase()}/content-api/pages?${buildQS(filters)}`);
        if (cancelled) return;
        setPages(res.data.items);
        setTotal(res.data.total);
      } catch {
        if (!cancelled) { setPages([]); setTotal(0); }
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => { cancelled = true; };
  }, [filters]);

  React.useEffect(() => {
    // Evict superseded cache versions (see FACETS_CACHE_KEY).
    try { window.localStorage.removeItem("cx_pages_facets"); } catch { /* disabled storage */ }
    axios.get(`${getApiBase()}/content-api/pages/facets`).then((r) => {
      setFacets(r.data);
      try { window.localStorage.setItem(FACETS_CACHE_KEY, JSON.stringify(r.data)); } catch { /* quota / disabled storage */ }
    }).catch(() => {});
  }, []);

  // Category dropdown cascades off the selected Vertical(s): when verticals are
  // chosen, only the categories that appear within them are offered (union). With
  // no vertical selected we fall back to the full category list.
  const categoryOptions = React.useMemo(() => {
    const vc = facets.vertical_categories;
    // Guard with `?? []`: a stale localStorage facets cache from a previous
    // deploy can lack `primary_categories`, and `undefined.map` would crash the
    // whole page on load (client-side exception).
    let list: string[];
    if (filters.vertical.length && vc) {
      const s = new Set<string>();
      filters.vertical.forEach((v) => (vc[v] || []).forEach((c) => s.add(c)));
      list = Array.from(s).sort((a, b) => a.localeCompare(b));
    } else {
      list = facets.primary_categories ?? [];
    }
    // Categories are slash-hierarchical slugs (e.g. "banking/cds"). Offer every
    // ancestor prefix as a derived "· all" option — but ONLY when no real
    // stored value already covers it in ANY slash shape ("/banking/" and a
    // derived "banking" are the same thing; the backend matches a selected
    // category slash-insensitively AND hierarchically, so the real option
    // alone already covers everything nested under it).
    const real = new Set(list.map(bareCategory));
    const parents = new Set<string>();
    for (const c of list) {
      const parts = bareCategory(c).split("/");
      for (let i = 1; i < parts.length; i++) {
        const prefix = parts.slice(0, i).join("/");
        if (prefix && !real.has(prefix)) parents.add(prefix);
      }
    }
    const opts = [
      ...list.map((c) => ({ label: c, value: c })),
      ...Array.from(parents).map((p) => ({ label: `${p} · all`, value: p })),
    ];
    opts.sort((a, b) => bareCategory(a.value).localeCompare(bareCategory(b.value)));
    return opts;
  }, [facets, filters.vertical]);

  // Product-name typeahead: options load on demand from the facet endpoint
  // (10k+ distinct names — too many to ship in the facets payload). Debounced,
  // min 2 chars, stale responses discarded by sequence number.
  const [productOptions, setProductOptions] = React.useState<string[]>([]);
  const [productMentionOptions, setProductMentionOptions] = React.useState<string[]>([]);
  const [productSearching, setProductSearching] = React.useState(false);
  const productSearchTimer = React.useRef<ReturnType<typeof setTimeout> | null>(null);
  const productSearchSeq = React.useRef(0);
  const onProductSearch = React.useCallback((q: string) => {
    if (productSearchTimer.current) clearTimeout(productSearchTimer.current);
    const query = q.trim();
    if (query.length < 2) {
      setProductOptions([]);
      setProductMentionOptions([]);
      setProductSearching(false);
      return;
    }
    setProductSearching(true);
    productSearchTimer.current = setTimeout(async () => {
      const seq = ++productSearchSeq.current;
      try {
        const params: Record<string, string> = { q: query };
        if (filters.include_mentions) params.include_mentions = "1";
        const res = await axios.get(`${getApiBase()}/content-api/pages/facets/products`, { params });
        if (seq === productSearchSeq.current) {
          setProductOptions(res.data?.products || []);
          setProductMentionOptions(res.data?.mention_products || []);
        }
      } catch {
        if (seq === productSearchSeq.current) {
          setProductOptions([]);
          setProductMentionOptions([]);
        }
      } finally {
        if (seq === productSearchSeq.current) setProductSearching(false);
      }
    }, 250);
  }, [filters.include_mentions]);
  const productSelectOptions = React.useMemo<DefaultOptionType[]>(() => {
    // Keep currently-selected values in the option list so their tags render
    // even after the search text (and therefore productOptions) has moved on.
    const s = new Set(productOptions);
    filters.product_search.forEach((v) => s.add(v));
    const components = Array.from(s).map((v) => ({ label: v, value: v }));
    // Mentions mode: mention product names come back as a separate list —
    // render them as a second option group so it's obvious which names are
    // catalogued components vs editorial article mentions.
    if (filters.include_mentions && productMentionOptions.length) {
      const compFolds = new Set(Array.from(s).map(foldName));
      const mentions = productMentionOptions
        .filter((v) => !compFolds.has(foldName(v)))
        .map((v) => ({ label: v, value: v }));
      if (mentions.length) {
        return [
          { label: "Components", options: components },
          { label: "Article mentions", options: mentions },
        ];
      }
    }
    return components;
  }, [productOptions, productMentionOptions, filters.product_search, filters.include_mentions]);
  // Brand dropdown options: flat component-brand list normally; grouped
  // Components / Article mentions when the in-dropdown mentions toggle is on.
  const brandSelectOptions = React.useMemo<DefaultOptionType[]>(() => {
    const components = (facets.brands || []).map((b) => ({ label: b, value: b }));
    if (!filters.include_mentions) return components;
    const compFolds = new Set((facets.brands || []).map(foldName));
    const mentions = (facets.mention_brands || [])
      .filter((b) => !compFolds.has(foldName(b)))
      .map((b) => ({ label: b, value: b }));
    if (!mentions.length) return components;
    return [
      { label: "Components", options: components },
      { label: "Article mentions", options: mentions },
    ];
  }, [facets.brands, facets.mention_brands, filters.include_mentions]);
  // Shared dropdown header for the Brand + Product selects: component search
  // is always on (the default); switching the toggle on additionally searches
  // editorial article mentions and unlocks the mention-name option groups.
  const mentionsDropdownHeader = React.useCallback(
    (menu: React.ReactNode) => (
      <>
        <div
          style={{
            padding: "4px 12px 6px", borderBottom: "1px solid #f0f0f0",
            display: "flex", alignItems: "center", gap: 8, cursor: "pointer",
          }}
          // Keep the select focused so interacting with the toggle doesn't
          // close the dropdown (standard AntD popupRender guard).
          onMouseDown={(e) => e.preventDefault()}
          // Whole row toggles, not just the small switch hit-target.
          onClick={() => setFilter({ include_mentions: filters.include_mentions ? undefined : "1" })}
        >
          <Switch
            size="small"
            checked={!!filters.include_mentions}
            onChange={(checked) => setFilter({ include_mentions: checked ? "1" : undefined })}
            // The switch toggles itself; don't let the click bubble to the
            // row handler (which would toggle straight back).
            onClick={(_, e) => e.stopPropagation()}
          />
          <span style={{ fontSize: 12 }}>Also search article mentions</span>
        </div>
        {menu}
      </>
    ),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [filters.include_mentions],
  );

  // Filters serialized for round-trip: passed as a `return` param on report
  // links so the report page's back-link restores the exact filter state.
  const returnQs = buildBrowserQS(filters);

  // "Matching products" column: only rendered while a brand / product-name /
  // product-ID filter is active — that's when the API includes matched_products
  // on each row (capped list + uncapped total), and when the user actually
  // wants to see WHICH products matched without opening the page report.
  const showMatchedProducts =
    filters.brand_name.length > 0 || filters.product_search.length > 0 || !!filters.product_id;
  // "Components + mentions" search scope is only meaningful while a brand or
  // product filter is active — that's when the backend OR-matches editorial
  // mentions and returns matched_mentions. The Mentions column follows the
  // same rule as the matched-products column: hidden until relevant.
  const mentionsInScope =
    !!filters.include_mentions && (filters.brand_name.length > 0 || filters.product_search.length > 0);
  const matchedLabel = (m: MatchedProduct) => m.product_name || m.brand_name || m.item_id || "?";
  const matchedTooltip = (m: MatchedProduct) => {
    const parts: string[] = [];
    if (m.brand_name) parts.push(m.brand_name);
    if (m.product_name) parts.push(m.product_name);
    let s = parts.join(" — ") || matchedLabel(m);
    if (m.item_id) s += ` (PID ${m.item_id})`;
    return s;
  };
  const mentionLabel = (m: MatchedMention) => m.product_name || m.brand_name || "?";
  const matchedProductsColumn: ColumnsType<Page>[number] = {
    // With mentions in scope a row can match via components, article mentions,
    // or both — green tags = components, amber tags = mentions in the article.
    title: mentionsInScope ? "Matches" : "Matching products",
    key: "matched_products",
    width: 220,
    render: (_: unknown, r: Page) => {
      const mp = r.matched_products || [];
      const total = r.matched_products_total ?? mp.length;
      const mm = mentionsInScope ? (r.matched_mentions || []) : [];
      if (!mp.length && !mm.length) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
      const overflow = mp.slice(3).map(matchedLabel);
      const beyondCap = total - mp.length;
      if (beyondCap > 0) overflow.push(`… +${beyondCap} more`);
      return (
        <Space size={4} wrap>
          {mp.slice(0, 3).map((m: MatchedProduct, i: number) => (
            <Tooltip key={i} title={matchedTooltip(m)}>
              <Tag style={{ fontSize: 10, margin: 0, color: "#166534", background: "#f0fdf4", borderColor: "#bbf7d0", maxWidth: 180, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {matchedLabel(m)}
              </Tag>
            </Tooltip>
          ))}
          {total > 3 && (
            <Tooltip title={overflow.join(", ")}>
              <Tag style={{ fontSize: 10, margin: 0, color: "#166534", background: "transparent", borderColor: "#bbf7d0" }}>+{total - 3}</Tag>
            </Tooltip>
          )}
          {mm.slice(0, 2).map((m: MatchedMention, i: number) => (
            <Tooltip key={`mm-${i}`} title={`${mentionLabel(m)} — mentioned ${m.count}× in the article text`}>
              <Tag style={{ fontSize: 10, margin: 0, color: "#9a3412", background: "#fff7ed", borderColor: "#fed7aa", maxWidth: 180, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {mentionLabel(m)} ·{m.count}
              </Tag>
            </Tooltip>
          ))}
          {mm.length > 2 && (
            <Tooltip title={mm.slice(2).map((m) => `${mentionLabel(m)} ×${m.count}`).join(", ")}>
              <Tag style={{ fontSize: 10, margin: 0, color: "#9a3412", background: "transparent", borderColor: "#fed7aa" }}>+{mm.length - 2}</Tag>
            </Tooltip>
          )}
        </Space>
      );
    },
  };

  const columns: ColumnsType<Page> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "url", "url_desc"),
      render: (u: string, r) => {
        const logoSrc = getLogoForUrl(u);
        return (
          <Space size={8} align="center">
            {logoSrc && (
              <span style={{ width: 18, height: 18, borderRadius: 4, overflow: "hidden", flexShrink: 0, display: "inline-flex" }}>
                <Image src={logoSrc} alt="" width={18} height={18} style={{ width: "100%", height: "100%", objectFit: "cover" }} />
              </span>
            )}
            <Link href={`/content/pages/${r.page_id}?url=${encodeURIComponent(r.url)}${returnQs ? `&return=${encodeURIComponent(returnQs)}` : ""}`} style={{ fontSize: 13, color: "#1d4ed8", fontWeight: 500 }}>
              {urlLabel(u)}
            </Link>
          </Space>
        );
      },
    },
    {
      title: "Type",
      dataIndex: "page_type",
      key: "page_type",
      width: 96,
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "page_type", "page_type_desc"),
      render: (t: string | null) =>
        t ? (
          <span style={{ fontSize: 10, color: "#94a3b8", fontWeight: 700, textTransform: "uppercase", letterSpacing: "0.05em" }}>
            {t}
          </span>
        ) : (
          <Text type="secondary" style={{ fontSize: 11 }}>—</Text>
        ),
    },
    {
      title: "Vertical",
      dataIndex: "vertical",
      key: "vertical",
      width: 120,
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "vertical", "vertical_desc"),
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12 }}>{v}</span> : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Category",
      dataIndex: "primary_category",
      key: "primary_category",
      width: 140,
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "category", "category_desc"),
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12, color: "#475569" }}>{v}</span> : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Components",
      key: "widgets",
      width: 184,
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "components_asc", "components_desc"),
      render: (_: any, r) => (
        <Space size={12} wrap>
          {WIDGET_ORDER.map((t) => {
            const n = r.card_type_counts[t];
            if (!n) return null;
            const cfg = WIDGET_LABELS[t];
            return (
              <Tooltip key={t} title={cfg?.label || t}>
                <span style={{ display: "inline-flex", alignItems: "center", gap: 4, fontSize: 12.5, color: cfg?.color, fontWeight: 600 }}>
                  {cfg?.icon}{n}
                </span>
              </Tooltip>
            );
          })}
        </Space>
      ),
    },
    {
      title: "Networks",
      key: "networks",
      width: 160,
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "networks_asc", "networks_desc"),
      render: (_: any, r) => (
        <Space size={4} wrap>
          {(r.networks || []).slice(0, 3).map((n) => (
            <Tag key={n} style={{ fontSize: 10, margin: 0, color: "#475569", background: "transparent", borderColor: "#e2e8f0" }}>{n}</Tag>
          ))}
          {(r.networks || []).length > 3 && (
            <Tooltip title={(r.networks || []).slice(3).join(", ")}>
              <Tag style={{ fontSize: 10, margin: 0, color: "#475569", background: "transparent", borderColor: "#e2e8f0" }}>+{(r.networks || []).length - 3}</Tag>
            </Tooltip>
          )}
        </Space>
      ),
    },
    ...(showMatchedProducts ? [matchedProductsColumn] : []),
    {
      title: "Cards",
      dataIndex: "cards_returned",
      key: "cards_returned",
      width: 70,
      align: "center",
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "cards_asc", "cards_desc"),
      render: (n: number) => <Text style={{ fontSize: 12 }}>{n}</Text>,
    },
    // Hidden until mentions are actually in the search scope (same pattern as
    // the matched-products column): total mention count linking to the
    // highlight view for the page's latest completed mentions run.
    ...(mentionsInScope ? ([{
      title: "Mentions",
      key: "mentions",
      width: 84,
      align: "center",
      render: (_: any, r: Page) =>
        r.mention_run_id != null ? (
          <Tooltip title="Open mentions highlight view">
            <Link
              href={`/content/mentions/highlight/${r.mention_run_id}`}
              style={{ fontSize: 12, color: "#1d4ed8", fontWeight: 600 }}
              onClick={(e) => e.stopPropagation()}
            >
              {r.mention_count ?? "view"}
            </Link>
          </Tooltip>
        ) : (
          <Text type="secondary" style={{ fontSize: 11 }}>—</Text>
        ),
    }] as ColumnsType<Page>) : []),
    {
      title: "Sessions",
      dataIndex: "sessions",
      key: "sessions",
      width: 90,
      align: "center",
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "sessions_asc", "sessions_desc"),
      render: (n: number | null) => (
        <Text style={{ fontSize: 12 }}>{n == null ? "—" : n.toLocaleString()}</Text>
      ),
    },
    {
      title: "Status",
      dataIndex: "status_code",
      key: "status_code",
      width: 80,
      align: "center",
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "status_asc", "status_desc"),
      render: (c: number | null) => {
        if (c == null) return <Text style={{ fontSize: 12 }}>—</Text>;
        const color = c >= 200 && c < 300 ? "#16a34a" : c >= 300 && c < 400 ? "#2563eb" : "#dc2626";
        return <Text style={{ fontSize: 12, color, fontWeight: 600 }}>{c}</Text>;
      },
    },
    {
      title: "Last catalogued",
      key: "run_at",
      width: 120,
      align: "center",
      sorter: true,
      sortOrder: columnSortOrder(filters.sort, "recent", "run_at_asc"),
      render: (_: any, r) => (
        <Text style={{ fontSize: 11 }}>
          {r.run_at ? new Date(r.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "2-digit" }) : "—"}
        </Text>
      ),
    },
    {
      title: "",
      key: "open",
      width: 44,
      render: (_: unknown, r: Page) => (
        <Tooltip title="Open live page in new tab">
          <a href={r.url} target="_blank" rel="noreferrer" onClick={(e) => e.stopPropagation()}>
            <Button size="small" type="text" icon={<ExportOutlined />} />
          </a>
        </Tooltip>
      ),
    },
    {
      title: "",
      key: "preview",
      width: 48,
      render: (_: any, r) => (
        <Tooltip title="Preview data">
          <Button
            size="small"
            type="text"
            icon={<EyeOutlined />}
            onClick={() => setPreview({ pageId: r.page_id, url: r.url })}
          />
        </Tooltip>
      ),
    },
  ];

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope" style={{ maxWidth: 1400, margin: "0 auto", padding: "28px 24px 48px" }}>
        {contextHolder}
        {/* Title + filters, merged into one header card */}
        <Card size="small" className="cx-card" style={{ marginBottom: 12 }} styles={{ body: { padding: "24px 20px" } }}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-end", gap: 16, flexWrap: "wrap" }}>
            <div>
              <h1 style={{ margin: 0, fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.05, color: "#0f172a" }}>
                Content <span className="cx-gradient-text">Catalogue</span>
              </h1>
              <Text style={{ color: "#64748b", fontSize: 13 }}>
                Browse, filter and export every catalogued component across all pages.
              </Text>
              {me?.email && (
                <div style={{ marginTop: 4 }}>
                  <Text style={{ color: "#94a3b8", fontSize: 12 }}>
                    Signed in as {me.name ? `${me.name} · ` : ""}{me.email}
                  </Text>
                </div>
              )}
            </div>
            <Space size={8} wrap>
              <Text type="secondary" style={{ fontSize: 12 }}>
                {total ? `${Math.min(filters.offset + 1, total)}–${Math.min(filters.offset + filters.limit, total)} of ${total}` : "—"}
              </Text>
              <Button icon={<ClearOutlined />} size="small" disabled={activeFilterCount === 0} onClick={clearFilters}>
                Clear{activeFilterCount ? ` (${activeFilterCount})` : ""}
              </Button>
              <Tooltip title="Save your current filters as your personal default">
                <Button icon={<StarOutlined />} size="small" loading={savingDefault} onClick={saveDefaults}>
                  Save as default
                </Button>
              </Tooltip>
              <Tooltip title="Copy every matching URL (all pages, not just this one) to your clipboard">
                <Button icon={<CopyOutlined />} size="small" loading={copying} onClick={copyUrls}>
                  Copy URLs
                </Button>
              </Tooltip>
              <Tooltip title="One row per page in the current filtered result (same N as the table)">
                <Button
                  href={buildExportUrl(filters, "pages")}
                  icon={<DownloadOutlined />}
                  size="small"
                  target="_blank"
                  rel="noreferrer"
                >
                  Export ({total})
                </Button>
              </Tooltip>
              <Tooltip title="One row per product card on those pages (deduped; respects brand/component filters)">
                <Button
                  href={buildExportUrl(filters, "cards")}
                  icon={<DownloadOutlined />}
                  size="small"
                  target="_blank"
                  rel="noreferrer"
                >
                  Export cards
                </Button>
              </Tooltip>
              <Link href="/content/pid-report">
                <Button className="cx-btn-gradient" size="small" icon={<TableOutlined />}>PID report</Button>
              </Link>
            </Space>
          </div>

          <div className="cx-accent" style={{ margin: "22px 0 22px" }} />

          <div key={resetKey} style={{ display: "grid", gridTemplateColumns: "repeat(12, 1fr)", gap: 12 }}>
            <div style={{ gridColumn: "span 4" }}>
              <Input.Search
                allowClear
                placeholder="Filter by URL"
                defaultValue={filters.search}
                onSearch={(v) => setFilter({ search: v || undefined })}
                enterButton={<Button className="cx-btn-gradient" icon={<SearchOutlined />} />}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                mode="multiple"
                showSearch allowClear placeholder="Vertical"
                maxTagCount="responsive"
                style={{ width: "100%" }}
                value={filters.vertical}
                onChange={(vals: string[]) => {
                  const patch: Partial<Filters> = { vertical: vals };
                  // Drop any selected categories that don't belong to the new set
                  // of verticals, so the two filters never contradict each other.
                  if (vals.length && filters.primary_category.length && facets.vertical_categories) {
                    const allowed = new Set<string>();
                    vals.forEach((v) => (facets.vertical_categories![v] || []).forEach((c) => allowed.add(c)));
                    // A selection may be a derived parent prefix (e.g. "banking"
                    // covering "banking/cds") — keep it if any allowed category
                    // sits underneath it. Compare on the bare (slash-stripped)
                    // form since stored values carry varying slash shapes.
                    const allowedBare = new Set(Array.from(allowed).map(bareCategory));
                    const allowedList = Array.from(allowedBare);
                    patch.primary_category = filters.primary_category.filter((c) => {
                      const cb = bareCategory(c);
                      return allowedBare.has(cb) || allowedList.some((a) => a.startsWith(cb + "/"));
                    });
                  }
                  setFilter(patch);
                }}
                options={(facets.verticals || []).map((v) => ({ label: v, value: v }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                mode="multiple"
                showSearch allowClear placeholder="Category"
                maxTagCount="responsive"
                style={{ width: "100%" }}
                value={filters.primary_category}
                onChange={(vals: string[]) => setFilter({ primary_category: vals })}
                options={categoryOptions}
              />
            </div>
            <div style={{ gridColumn: "span 2" }}>
              <PageTypeFilter
                options={facets.page_types || []}
                excluded={filters.page_type_exclude}
                onChange={(excluded) => setFilter({ page_type_exclude: excluded })}
              />
            </div>
            <div style={{ gridColumn: "span 3", display: "flex", gap: 4 }}>
              {REGION_BUTTONS.map((rb) => {
                const selected = filters.region === rb.value;
                return (
                  <Tooltip key={rb.value} title={rb.title}>
                    <button
                      type="button"
                      aria-label={rb.title}
                      aria-pressed={selected}
                      onClick={() => setFilter({ region: rb.value })}
                      style={{
                        flex: 1, minWidth: 0, height: 34,
                        display: "flex", alignItems: "center", justifyContent: "center",
                        padding: 0, cursor: "pointer",
                        border: "none", background: "transparent",
                      }}
                    >
                      {/* Circular flag chip. objectFit:cover fills the circle, so
                          every flag reads as a uniform round token regardless of
                          its native aspect ratio; selected = blue ring + lift. */}
                      <span
                        style={{
                          width: 24, height: 24, borderRadius: "50%", overflow: "hidden",
                          display: "inline-flex", flexShrink: 0, background: "#eef2f7",
                          boxShadow: selected
                            ? "0 0 0 2px #1d4ed8, 0 1px 3px rgba(29,78,216,0.35)"
                            : "0 0 0 1px rgba(15,23,42,0.12)",
                          opacity: selected ? 1 : 0.7,
                          transition: "opacity 120ms, box-shadow 120ms, transform 120ms",
                          transform: selected ? "scale(1.06)" : "none",
                        }}
                      >
                        {/* eslint-disable-next-line @next/next/no-img-element */}
                        <img
                          src={
                            rb.value === "all"
                              ? "https://cdn.jsdelivr.net/gh/twitter/twemoji@14.0.2/assets/72x72/1f30e.png"
                              : `https://flagcdn.com/w80/${rb.code}.png`
                          }
                          alt={rb.title}
                          width={24}
                          height={24}
                          style={{ width: "100%", height: "100%", objectFit: "cover", display: "block" }}
                        />
                      </span>
                    </button>
                  </Tooltip>
                );
              })}
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                mode="multiple"
                showSearch allowClear placeholder="Brand"
                maxTagCount="responsive"
                style={{ width: "100%" }}
                value={filters.brand_name}
                onChange={(vals: string[]) => setFilter({ brand_name: vals })}
                // Punctuation-insensitive search so "us bank" finds "U.S. Bank".
                // Group headers have no value — never match them.
                filterOption={(input, option) =>
                  option?.value != null &&
                  foldName(String(option.value)).includes(foldName(input))
                }
                popupRender={mentionsDropdownHeader}
                options={brandSelectOptions}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                mode="multiple"
                showSearch allowClear placeholder="Product (type to search)"
                maxTagCount="responsive"
                style={{ width: "100%" }}
                value={filters.product_search}
                onChange={(vals: string[]) => setFilter({ product_search: vals })}
                onSearch={onProductSearch}
                filterOption={false}
                // Never null: with zero options AND null notFoundContent,
                // rc-select doesn't mount the dropdown popup at all, which
                // would make the "Also search article mentions" checkbox
                // header unreachable until the user types. A hint keeps the
                // popup openable on plain click.
                notFoundContent={
                  productSearching ? (
                    <Spin size="small" />
                  ) : (
                    <div style={{ padding: "4px 8px", color: "#8c8c8c", fontSize: 12 }}>
                      Type to search product names
                    </div>
                  )
                }
                popupRender={mentionsDropdownHeader}
                options={productSelectOptions}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Input.Search
                allowClear
                placeholder="Product ID"
                defaultValue={filters.product_id}
                onSearch={(v) => setFilter({ product_id: v || undefined })}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Network"
                style={{ width: "100%" }}
                value={filters.network}
                onChange={(v) => setFilter({ network: v || undefined })}
                options={(facets.networks || []).map((n) => ({ label: n, value: n }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                allowClear
                placeholder="Is Indexable to Google"
                style={{ width: "100%" }}
                value={filters.is_indexable}
                onChange={(v) =>
                  setFilter({
                    is_indexable: (v as "yes" | "no" | "unknown" | undefined) || undefined,
                  })
                }
                options={[
                  { label: "Yes", value: "yes" },
                  { label: "No", value: "no" },
                  { label: "Unknown", value: "unknown" },
                ]}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Input.Search
                allowClear
                placeholder="Affiliate link (URL substring)"
                defaultValue={filters.affiliate_search}
                onSearch={(v) => setFilter({ affiliate_search: v || undefined })}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <ComponentFilter
                value={filters.component_filters}
                onChange={(v) => setFilter({ component_filters: v })}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                style={{ width: "100%" }}
                value={filters.sort || "recent"}
                onChange={(v) => setFilter({ sort: v })}
                options={SORT_OPTIONS}
              />
            </div>
          </div>

          {activeChips.length > 0 && (
            <div style={{ marginTop: 12, display: "flex", flexWrap: "wrap", gap: 6, alignItems: "center" }}>
              <Text type="secondary" style={{ fontSize: 12 }}>Active:</Text>
              {activeChips.map((chip) => (
                <Tag
                  key={chip.key}
                  closable
                  onClose={(e) => { e.preventDefault(); chip.onClose(); }}
                  style={{ fontSize: 11, margin: 0 }}
                  color="blue"
                >
                  {chip.label}
                </Tag>
              ))}
            </div>
          )}
        </Card>

        <Card size="small" className="cx-card cx-row-zebra" styles={{ body: { padding: 0 } }}>
          {loading && <div className="cx-loading" />}
          <ConfigProvider
            theme={{
              components: {
                Table: {
                  headerBg: "#1d4ed8",
                  headerColor: "#ffffff",
                  headerSortActiveBg: "#1e40af",
                  headerSortHoverBg: "#2563eb",
                  headerSplitColor: "rgba(255,255,255,0.22)",
                  borderColor: "#e6ebf2",
                },
              },
            }}
          >
            <Table<Page>
              dataSource={pages}
              columns={columns}
              rowKey={(r) => r.page_id}
              pagination={false}
              size="small"
              loading={loading}
              onChange={(_p, _f, sorter) => {
                const s = Array.isArray(sorter) ? sorter[0] : sorter;
                const next = sortKeyFromColumn(s?.columnKey, s?.order);
                setFilter({ sort: next || "recent" });
              }}
            />
          </ConfigProvider>
          <div style={{ padding: "12px 16px", display: "flex", justifyContent: "flex-end" }}>
            <Pagination
              current={Math.floor(filters.offset / filters.limit) + 1}
              pageSize={filters.limit}
              total={total}
              onChange={(p, ps) => setFilter({ offset: (p - 1) * ps, limit: ps })}
              showSizeChanger
              pageSizeOptions={[25, 50, 100, 200] as unknown as string[]}
              showTotal={(t) => `${t} pages`}
              size="small"
            />
          </div>
        </Card>

        <PreviewModal
          pageId={preview?.pageId ?? null}
          url={preview?.url ?? null}
          open={preview != null}
          onClose={() => setPreview(null)}
          returnQs={returnQs}
        />
      </div>
    </ConfigProvider>
  );
}

// ─── nav bar shared across content pages ────────────────────────────────

export function NavBar({ active }: { active: "pages" | "todo" | "runs" | "batch" | "history" | "review" | "prompts" | "regression" | "qa" | "freshness" | "deterministic" }) {
  const item = (key: string, href: string, label: string) => (
    <Link
      key={key}
      href={href}
      style={{
        fontSize: 12,
        fontWeight: active === key ? 700 : 500,
        color: active === key ? "#4338ca" : "#64748b",
        textDecoration: "none",
        padding: "6px 12px",
        borderRadius: 8,
        border: active === key ? "1px solid #c7d2fe" : "1px solid transparent",
        background: active === key ? "#eef2ff" : "transparent",
      }}
    >
      {label}
    </Link>
  );
  return (
    <div style={{ display: "flex", alignItems: "center", gap: 4, marginBottom: 16, flexWrap: "wrap" }}>
      {item("pages", "/content", "Pages")}
      {item("todo", "/content/todo", "To Do")}
      {item("runs", "/content/runs", "Runs")}
      {item("deterministic", "/content/deterministic", "Deterministic")}
      {item("review", "/content/review", "Review")}
      {item("batch", "/content/batch", "Batch validate")}
      {item("history", "/content/history", "Validation history")}
      {item("prompts", "/content/prompts", "Prompts")}
      {item("qa", "/content/qa", "Dual QA")}
      {item("regression", "/content/regression", "Regression")}
      {item("freshness", "/content/freshness", "Freshness")}
    </div>
  );
}
