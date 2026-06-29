"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import Image from "next/image";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  Pagination, ConfigProvider, Popover, Divider, Checkbox, Modal, Spin, Empty,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  SearchOutlined, DownloadOutlined, IdcardOutlined, TableOutlined,
  SwapOutlined, StarOutlined, BuildOutlined, VerticalAlignTopOutlined,
  CreditCardOutlined, ClearOutlined, EyeOutlined, LinkOutlined, GlobalOutlined,
} from "@ant-design/icons";

const { Text } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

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
  run_id: number | null;
  run_at: string | null;
  cards_returned: number;
  card_type_counts: Record<string, number>;
  networks: string[];
};

type Facets = {
  verticals: string[];
  primary_categories: string[];
  vertical_categories?: Record<string, string[]>;
  page_types: string[];
  networks: string[];
};

type Region = "us" | "uk" | "ca" | "au" | "all";

type Filters = {
  search?: string;
  vertical?: string;
  primary_category?: string;
  page_type?: string;
  region: Region;
  component_filters?: string[];
  brand_name?: string;
  product_id?: string;
  network?: string;
  affiliate_search?: string;
  sort?: string;
  limit: number;
  offset: number;
};

const SORT_OPTIONS = [
  { label: "Recently catalogued", value: "recent" },
  { label: "Most cards", value: "cards_desc" },
  { label: "Fewest cards", value: "cards_asc" },
  { label: "URL (A–Z)", value: "url" },
];

// Country selector: flag buttons + a globe for worldwide (the default). Order
// puts Worldwide first so the default sits at the head of the group.
const REGION_BUTTONS: { value: Region; flag: string; title: string }[] = [
  { value: "all", flag: "", title: "Worldwide" },
  { value: "us", flag: "\u{1F1FA}\u{1F1F8}", title: "US" },
  { value: "uk", flag: "\u{1F1EC}\u{1F1E7}", title: "UK" },
  { value: "ca", flag: "\u{1F1E8}\u{1F1E6}", title: "Canada" },
  { value: "au", flag: "\u{1F1E6}\u{1F1FA}", title: "Australia" },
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

// ─── component filter dropdown (mirrors /content) ────────────────────────────

const COMPONENT_OPTIONS = [
  { value: "has_fpo", label: "FPO" },
  { value: "has_credit_card_fpo", label: "Credit Card FPO" },
  { value: "has_product_card", label: "Product Card" },
  { value: "has_cta_builder", label: "CTA Builder" },
];

function ComponentFilter({
  value, onChange,
}: { value: string[]; onChange: (v: string[]) => void }) {
  const [open, setOpen] = React.useState(false);
  const total = COMPONENT_OPTIONS.length;
  const excluded = total - value.length;
  const isActive = excluded > 0;
  const triggerLabel = excluded === 0 ? "Components: all" : `Components: excluding ${excluded}`;

  const content = (
    <div style={{ minWidth: 200 }}>
      <div style={{ fontSize: 11, color: "#64748b", marginBottom: 8 }}>
        Untick a component to hide pages that contain it.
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
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange(COMPONENT_OPTIONS.map((o) => o.value))}>Tick all</Button>
        <Button size="small" type="link" style={{ padding: 0 }} onClick={() => onChange([])}>Untick all</Button>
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
  pageId, url, open, onClose,
}: { pageId: string | null; url: string | null; open: boolean; onClose: () => void }) {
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
    axios.get(`${API_BASE}/content-api/pages/${pageId}${qs}`)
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
            <div style={{ marginLeft: "auto", textAlign: "right" }}>
              {detail.run.run_at && (
                <div style={{ fontSize: 11, color: "#94a3b8" }}>
                  Catalogued {new Date(detail.run.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "numeric" })}
                </div>
              )}
              <Link href={`/content/pages/${detail.page_id}?url=${encodeURIComponent(detail.url)}`} style={{ fontSize: 12, color: "#1d4ed8", fontWeight: 600 }}>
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

function buildQS(filters: Filters): string {
  const usp = new URLSearchParams();
  if (filters.search) usp.set("search", filters.search);
  if (filters.vertical) usp.set("vertical", filters.vertical);
  if (filters.primary_category) usp.set("primary_category", filters.primary_category);
  if (filters.page_type) usp.set("page_type", filters.page_type);
  if (filters.region) usp.set("region", filters.region);
  if (filters.brand_name) usp.set("brand_name", filters.brand_name);
  if (filters.product_id) usp.set("product_id", filters.product_id);
  if (filters.network) usp.set("network", filters.network);
  if (filters.affiliate_search) usp.set("affiliate_search", filters.affiliate_search);
  if (filters.component_filters && filters.component_filters.length) {
    usp.set("component_filters", filters.component_filters.join(","));
  }
  if (filters.sort) usp.set("sort", filters.sort);
  usp.set("limit", String(filters.limit));
  usp.set("offset", String(filters.offset));
  return usp.toString();
}

function buildExportUrl(filters: Filters): string {
  const usp = new URLSearchParams();
  if (filters.search) usp.set("search", filters.search);
  if (filters.vertical) usp.set("vertical", filters.vertical);
  if (filters.primary_category) usp.set("primary_category", filters.primary_category);
  if (filters.page_type) usp.set("page_type", filters.page_type);
  if (filters.region) usp.set("region", filters.region);
  if (filters.brand_name) usp.set("brand_name", filters.brand_name);
  if (filters.product_id) usp.set("product_id", filters.product_id);
  if (filters.network) usp.set("network", filters.network);
  if (filters.affiliate_search) usp.set("affiliate_search", filters.affiliate_search);
  if (filters.component_filters && filters.component_filters.length) {
    usp.set("component_filters", filters.component_filters.join(","));
  }
  return `${API_BASE}/content-api/pages/export.csv?${usp.toString()}`;
}

// ─── main page ───────────────────────────────────────────────────────────────

const DEFAULT_COMPONENTS = COMPONENT_OPTIONS.map((o) => o.value);

export default function ContentBetaPagesPage() {
  const [filters, setFilters] = React.useState<Filters>({
    region: "all",
    limit: 50,
    offset: 0,
    sort: "recent",
    component_filters: DEFAULT_COMPONENTS,
  });
  const [pages, setPages] = React.useState<Page[]>([]);
  const [total, setTotal] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  // Filter facets (verticals / categories / page types / networks) come from
  // /pages/facets. They barely change, so seed the dropdowns instantly from the
  // last-cached copy (localStorage) to avoid the empty-flash on every load, then
  // refresh from the API in the background. Frontend-only — no backend change.
  const [facets, setFacets] = React.useState<Facets>(() => {
    if (typeof window !== "undefined") {
      try {
        const cached = window.localStorage.getItem("cx_pages_facets");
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
    setFilters((f) => ({
      region: "all",
      limit: f.limit,
      offset: 0,
      sort: "recent",
      component_filters: DEFAULT_COMPONENTS,
    }));
    setResetKey((k) => k + 1);
  }, []);

  const activeFilterCount =
    (filters.search ? 1 : 0) +
    (filters.vertical ? 1 : 0) +
    (filters.primary_category ? 1 : 0) +
    (filters.page_type ? 1 : 0) +
    (filters.region && filters.region !== "all" ? 1 : 0) +
    (filters.brand_name ? 1 : 0) +
    (filters.product_id ? 1 : 0) +
    (filters.network ? 1 : 0) +
    (filters.affiliate_search ? 1 : 0) +
    ((filters.component_filters || []).length !== DEFAULT_COMPONENTS.length ? 1 : 0);

  // Removable chips summarising what's currently filtered. Removing a chip clears
  // that one filter (and bumps resetKey so the matching uncontrolled input clears
  // its text). Mirrors the at-a-glance filter summary on /sem.
  const REGION_LABELS: Record<Region, string> = {
    us: "US", uk: "UK", ca: "Canada", au: "Australia", all: "Worldwide",
  };
  const activeChips: { key: string; label: string; onClose: () => void }[] = [];
  if (filters.search) activeChips.push({ key: "search", label: `URL: ${filters.search}`, onClose: () => { setFilter({ search: undefined }); setResetKey((k) => k + 1); } });
  if (filters.vertical) activeChips.push({ key: "vertical", label: `Vertical: ${filters.vertical}`, onClose: () => setFilter({ vertical: undefined }) });
  if (filters.primary_category) activeChips.push({ key: "primary_category", label: `Category: ${filters.primary_category}`, onClose: () => setFilter({ primary_category: undefined }) });
  if (filters.page_type) activeChips.push({ key: "page_type", label: `Page type: ${filters.page_type}`, onClose: () => setFilter({ page_type: undefined }) });
  if (filters.region && filters.region !== "all") activeChips.push({ key: "region", label: `Region: ${REGION_LABELS[filters.region]}`, onClose: () => setFilter({ region: "all" }) });
  if (filters.brand_name) activeChips.push({ key: "brand_name", label: `Brand: ${filters.brand_name}`, onClose: () => { setFilter({ brand_name: undefined }); setResetKey((k) => k + 1); } });
  if (filters.product_id) activeChips.push({ key: "product_id", label: `Product ID: ${filters.product_id}`, onClose: () => { setFilter({ product_id: undefined }); setResetKey((k) => k + 1); } });
  if (filters.network) activeChips.push({ key: "network", label: `Network: ${filters.network}`, onClose: () => setFilter({ network: undefined }) });
  if (filters.affiliate_search) activeChips.push({ key: "affiliate_search", label: `Affiliate link: ${filters.affiliate_search}`, onClose: () => { setFilter({ affiliate_search: undefined }); setResetKey((k) => k + 1); } });
  if ((filters.component_filters || []).length !== DEFAULT_COMPONENTS.length) {
    const excluded = DEFAULT_COMPONENTS.length - (filters.component_filters || []).length;
    activeChips.push({ key: "component_filters", label: `Components: excluding ${excluded}`, onClose: () => setFilter({ component_filters: DEFAULT_COMPONENTS }) });
  }

  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      try {
        const res = await axios.get(`${API_BASE}/content-api/pages?${buildQS(filters)}`);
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
    axios.get(`${API_BASE}/content-api/pages/facets`).then((r) => {
      setFacets(r.data);
      try { window.localStorage.setItem("cx_pages_facets", JSON.stringify(r.data)); } catch { /* quota / disabled storage */ }
    }).catch(() => {});
  }, []);

  // Category dropdown cascades off the selected Vertical: when a vertical is
  // chosen, only the categories that appear within it are offered. With no
  // vertical selected we fall back to the full category list.
  const categoryOptions = React.useMemo(() => {
    const vc = facets.vertical_categories;
    // Guard with `?? []`: a stale localStorage facets cache from a previous
    // deploy can lack `primary_categories`, and `undefined.map` would crash the
    // whole page on load (client-side exception).
    const list = (filters.vertical && vc && vc[filters.vertical]
      ? vc[filters.vertical]
      : facets.primary_categories) ?? [];
    return list.map((c) => ({ label: c, value: c }));
  }, [facets, filters.vertical]);

  const columns: ColumnsType<Page> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => {
        const logoSrc = getLogoForUrl(u);
        return (
          <Space size={8} align="center">
            {logoSrc && (
              <span style={{ width: 18, height: 18, borderRadius: 4, overflow: "hidden", flexShrink: 0, display: "inline-flex" }}>
                <Image src={logoSrc} alt="" width={18} height={18} style={{ width: "100%", height: "100%", objectFit: "cover" }} />
              </span>
            )}
            <Link href={`/content/pages/${r.page_id}?url=${encodeURIComponent(r.url)}`} style={{ fontSize: 13, color: "#1d4ed8", fontWeight: 500 }}>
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
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12 }}>{v}</span> : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Category",
      dataIndex: "primary_category",
      key: "primary_category",
      width: 140,
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12, color: "#475569" }}>{v}</span> : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Components",
      key: "widgets",
      width: 184,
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
    {
      title: "Cards",
      dataIndex: "cards_returned",
      key: "cards_returned",
      width: 70,
      align: "center",
      render: (n: number) => <Text style={{ fontSize: 12 }}>{n}</Text>,
    },
    {
      title: "Sessions",
      dataIndex: "sessions",
      key: "sessions",
      width: 90,
      align: "center",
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
      render: (_: any, r) => (
        <Text style={{ fontSize: 11 }}>
          {r.run_at ? new Date(r.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "2-digit" }) : "—"}
        </Text>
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
            </div>
            <Space size={8} wrap>
              <Text type="secondary" style={{ fontSize: 12 }}>
                {total ? `${Math.min(filters.offset + 1, total)}–${Math.min(filters.offset + filters.limit, total)} of ${total}` : "—"}
              </Text>
              <Button icon={<ClearOutlined />} size="small" disabled={activeFilterCount === 0} onClick={clearFilters}>
                Clear{activeFilterCount ? ` (${activeFilterCount})` : ""}
              </Button>
              <a href={buildExportUrl(filters)} download>
                <Button icon={<DownloadOutlined />} size="small">Export ({total})</Button>
              </a>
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
                showSearch allowClear placeholder="Vertical"
                style={{ width: "100%" }}
                value={filters.vertical}
                onChange={(v) => {
                  const vert = v || undefined;
                  const patch: Partial<Filters> = { vertical: vert };
                  // Drop the selected category if it doesn't belong to the new
                  // vertical, so the two filters never contradict each other.
                  const allowed = vert ? facets.vertical_categories?.[vert] : undefined;
                  if (filters.primary_category && allowed && !allowed.includes(filters.primary_category)) {
                    patch.primary_category = undefined;
                  }
                  setFilter(patch);
                }}
                options={(facets.verticals || []).map((v) => ({ label: v, value: v }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Category"
                style={{ width: "100%" }}
                value={filters.primary_category}
                onChange={(v) => setFilter({ primary_category: v || undefined })}
                options={categoryOptions}
              />
            </div>
            <div style={{ gridColumn: "span 2" }}>
              <Select
                showSearch allowClear placeholder="Page type"
                style={{ width: "100%" }}
                value={filters.page_type}
                onChange={(v) => setFilter({ page_type: v || undefined })}
                options={(facets.page_types || []).map((p) => ({ label: p, value: p }))}
              />
            </div>
            <div style={{ gridColumn: "span 3", display: "flex", gap: 4 }}>
              {REGION_BUTTONS.map((rb) => {
                const selected = filters.region === rb.value;
                return (
                  <Tooltip key={rb.value} title={rb.title}>
                    <Button
                      style={{
                        flex: 1, padding: 0, minWidth: 0,
                        borderColor: selected ? "#1d4ed8" : undefined,
                        background: selected ? "#eff6ff" : undefined,
                        color: selected ? "#1d4ed8" : undefined,
                        fontWeight: selected ? 700 : undefined,
                      }}
                      onClick={() => setFilter({ region: rb.value })}
                    >
                      {rb.value === "all"
                        ? <GlobalOutlined style={{ fontSize: 15 }} />
                        : <span style={{ fontSize: 15, lineHeight: 1 }}>{rb.flag}</span>}
                    </Button>
                  </Tooltip>
                );
              })}
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Input.Search
                allowClear
                placeholder="Brand name"
                defaultValue={filters.brand_name}
                onSearch={(v) => setFilter({ brand_name: v || undefined })}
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
              <Input.Search
                allowClear
                placeholder="Affiliate link (URL substring)"
                defaultValue={filters.affiliate_search}
                onSearch={(v) => setFilter({ affiliate_search: v || undefined })}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <ComponentFilter
                value={filters.component_filters || []}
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
