"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  Pagination, ConfigProvider, Statistic, Segmented, Alert, Popover, Empty,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  SearchOutlined, DownloadOutlined, ArrowLeftOutlined,
  FileTextOutlined, ShoppingOutlined, RightOutlined,
} from "@ant-design/icons";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

type Region = "us" | "uk" | "ca" | "au" | "all";

type ComponentProducts = Record<string, number>;
type OverviewSub = { sub_vertical: string; page_count: number; product_count: number; component_products?: ComponentProducts };
type OverviewVertical = { vertical: string; page_count: number; product_count: number; component_products?: ComponentProducts; sub_verticals: OverviewSub[] };
type OverviewTotals = { page_count: number; product_count: number; component_products?: ComponentProducts };

type ProductRef = { pid: string; product_name: string; brand_name: string };
type PageRow = {
  post_id: string;
  url: string;
  sub_vertical: string | null;
  vertical: string | null;
  page_type: string | null;
  sessions: number | null;
  run_at: string | null;
  product_count: number;
  products: ProductRef[];
  component_types: string[];
  networks: string[];
};

type PageLink = { post_id: string; url: string };
type ProductRow = {
  pid: string;
  product_name: string;
  brand_name: string;
  networks: string[];
  component_types: string[];
  page_count: number;
  pages: PageLink[];
};

type Scope = { vertical: string; sub_vertical: string };
type ViewMode = "pages" | "products";

const COMPONENT_LABELS: Record<string, string> = {
  fpo: "FPO",
  credit_card_fpo: "Credit-card FPO",
  product_card: "Product card",
  table_widget: "Table widget",
  cta_builder: "CTA builder",
};

const PLACEHOLDER_SUB = "Uncategorised";
const PLACEHOLDER_VERT = "Unclassified";

function componentLabel(t: string): string {
  return COMPONENT_LABELS[t] || t || "—";
}

function urlLabel(u: string): string {
  try {
    const p = new URL(u);
    return p.pathname.replace(/\/$/, "") || u;
  } catch {
    return u;
  }
}

function scopeParams(scope: Scope): Record<string, string> | null {
  // sub_vertical is the first /advisor/<segment>/ URL subfolder (matches the
  // overview grouping), scoped server-side by URL path — not primary_category.
  if (scope.sub_vertical && scope.sub_vertical !== PLACEHOLDER_SUB) {
    return { sub_vertical: scope.sub_vertical };
  }
  if (scope.vertical && scope.vertical !== PLACEHOLDER_VERT) {
    return { vertical: scope.vertical };
  }
  return null;
}

// Build a /pid-report/export.csv URL from a flat param map. The export endpoint
// allows any scope level — whole region (just `region`), one vertical, or one
// sub-vertical (the first /advisor/<segment>/ URL subfolder).
function buildExportUrl(params: Record<string, string>): string {
  const usp = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => { if (v) usp.set(k, v); });
  return `${API_BASE}/content-api/pid-report/export.csv?${usp.toString()}`;
}

// ─── overview (card navigation) ─────────────────────────────────────────────────

function fmt(n: number): string {
  return n.toLocaleString();
}

// Compact "products by component type" breakdown: one chip per component family
// showing the distinct-PID count. Rendered at every report level.
function ComponentBreakdown({ data, muted }: { data?: ComponentProducts; muted?: boolean }) {
  const entries = Object.entries(data || {}).filter(([, n]) => n > 0);
  if (entries.length === 0) return null;
  return (
    <div style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
      {entries.map(([k, n]) => (
        <span
          key={k}
          style={{
            display: "inline-flex",
            alignItems: "baseline",
            gap: 4,
            fontSize: 11,
            color: muted ? "#64748b" : "#334155",
            background: "#f1f5f9",
            border: "1px solid #e2e8f0",
            borderRadius: 999,
            padding: "1px 9px",
          }}
        >
          <span style={{ fontWeight: 700, color: muted ? "#475569" : "#0f172a" }}>{fmt(n)}</span>
          {componentLabel(k)}
        </span>
      ))}
    </div>
  );
}

function StatTile({ label, value, accent }: { label: string; value: number; accent?: string }) {
  return (
    <div
      style={{
        background: "#fff",
        border: "1px solid #e8ebf2",
        borderRadius: 14,
        padding: "14px 18px",
        display: "flex",
        flexDirection: "column",
        gap: 2,
      }}
    >
      <span style={{ fontSize: 24, fontWeight: 800, color: accent || "#0f172a", lineHeight: 1.1 }}>
        {fmt(value)}
      </span>
      <span style={{ fontSize: 11, textTransform: "uppercase", letterSpacing: 0.5, color: "#94a3b8", fontWeight: 600 }}>
        {label}
      </span>
    </div>
  );
}

// The one accent colour used across the report. A single restrained hue, applied
// only as thin lines — no fills, no per-card rainbow. Blue, to match the rest of
// the catalogue design system.
const ACCENT = "#2563eb";

function SubCard({ sub, onPick }: { sub: OverviewSub; onPick: () => void }) {
  return (
    <div
      role="button"
      onClick={onPick}
      className="elevate"
      style={{
        cursor: "pointer",
        border: "1px solid #e8ebf2",
        borderTop: `2px solid ${ACCENT}`,
        borderRadius: 12,
        padding: "12px 14px",
        background: "#fff",
        display: "flex",
        flexDirection: "column",
        gap: 10,
      }}
    >
      <Text strong style={{ fontSize: 13, color: "#1e293b" }} ellipsis={{ tooltip: sub.sub_vertical }}>
        {sub.sub_vertical}
      </Text>
      <div style={{ display: "flex", gap: 20 }}>
        <div style={{ display: "flex", flexDirection: "column" }}>
          <span style={{ fontSize: 17, fontWeight: 700, color: "#0f172a", lineHeight: 1.1 }}>{fmt(sub.page_count)}</span>
          <span style={{ fontSize: 10, textTransform: "uppercase", letterSpacing: 0.4, color: "#94a3b8", fontWeight: 600 }}>Pages</span>
        </div>
        <div style={{ display: "flex", flexDirection: "column" }}>
          <span style={{ fontSize: 17, fontWeight: 700, color: sub.product_count ? "#0f172a" : "#cbd5e1", lineHeight: 1.1 }}>{fmt(sub.product_count)}</span>
          <span style={{ fontSize: 10, textTransform: "uppercase", letterSpacing: 0.4, color: "#94a3b8", fontWeight: 600 }}>Products</span>
        </div>
      </div>
      {sub.component_products && Object.keys(sub.component_products).length > 0 && (
        <ComponentBreakdown data={sub.component_products} muted />
      )}
    </div>
  );
}

function Overview({
  region, onRegion, onPick,
}: {
  region: Region;
  onRegion: (r: Region) => void;
  onPick: (s: Scope) => void;
}) {
  const [data, setData] = React.useState<OverviewVertical[]>([]);
  const [serverTotals, setServerTotals] = React.useState<OverviewTotals | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [q, setQ] = React.useState("");

  React.useEffect(() => {
    let cancelled = false;
    setLoading(true);
    axios
      .get(`${API_BASE}/content-api/pid-report/overview?region=${region}`)
      .then((res) => {
        if (cancelled) return;
        setData(res.data.verticals || []);
        setServerTotals(res.data.totals || null);
      })
      .catch(() => { if (!cancelled) { setData([]); setServerTotals(null); } })
      .finally(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
  }, [region]);

  const needle = q.trim().toLowerCase();
  const filtered = data
    .map((v) => ({
      ...v,
      sub_verticals: needle
        ? v.sub_verticals.filter((s) => s.sub_vertical.toLowerCase().includes(needle) || v.vertical.toLowerCase().includes(needle))
        : v.sub_verticals,
    }))
    .filter((v) => v.sub_verticals.length > 0);

  // Default: open the first (largest) vertical. While searching, expand every
  // vertical that still has matches so results aren't hidden behind a panel.
  const [openKeys, setOpenKeys] = React.useState<string[]>([]);
  React.useEffect(() => {
    if (needle) setOpenKeys(filtered.map((v) => v.vertical));
    else if (data.length) setOpenKeys([data[0].vertical]);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [needle, data]);

  const totals = React.useMemo(() => {
    let pages = 0, products = 0, subs = 0;
    data.forEach((v) => { pages += v.page_count; products += v.product_count; subs += v.sub_verticals.length; });
    return { pages, products, subs, verticals: data.length };
  }, [data]);
  const maxVertPages = Math.max(1, ...data.map((v) => v.page_count));

  const toggle = (key: string) =>
    setOpenKeys((cur) => (cur.includes(key) ? cur.filter((k) => k !== key) : [...cur, key]));

  return (
    <>
      <div
        style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(130px, 1fr))",
          gap: 12,
          marginBottom: 12,
        }}
      >
        <StatTile label="Verticals" value={totals.verticals} />
        <StatTile label="Sub-verticals" value={totals.subs} />
        <StatTile label="Pages" value={totals.pages} />
        <StatTile label="Products" value={totals.products} accent={totals.products ? undefined : "#cbd5e1"} />
      </div>

      {/* Grand-total products-by-component breakdown + whole-region export. */}
      <div
        style={{
          display: "flex",
          gap: 12,
          alignItems: "center",
          justifyContent: "space-between",
          flexWrap: "wrap",
          marginBottom: 16,
        }}
      >
        <Space size={8} align="center" wrap>
          <Text style={{ fontSize: 11, textTransform: "uppercase", letterSpacing: 0.5, color: "#94a3b8", fontWeight: 600 }}>
            Products by component
          </Text>
          {serverTotals?.component_products && Object.keys(serverTotals.component_products).length > 0
            ? <ComponentBreakdown data={serverTotals.component_products} />
            : <Text type="secondary" style={{ fontSize: 12 }}>—</Text>}
        </Space>
        <a href={buildExportUrl({ region })} download>
          <Button className="cx-btn-gradient" icon={<DownloadOutlined />}>
            Export all ({region.toUpperCase()})
          </Button>
        </a>
      </div>

      <div
        style={{
          display: "flex",
          gap: 12,
          alignItems: "center",
          justifyContent: "space-between",
          flexWrap: "wrap",
          marginBottom: 16,
        }}
      >
        <Input
          allowClear
          prefix={<SearchOutlined />}
          placeholder="Find a sub-vertical or vertical"
          style={{ maxWidth: 340, flex: "1 1 240px" }}
          value={q}
          onChange={(e) => setQ(e.target.value)}
        />
        <Space size={8} wrap>
          <Button size="small" onClick={() => setOpenKeys(filtered.map((v) => v.vertical))}>Expand all</Button>
          <Button size="small" onClick={() => setOpenKeys([])}>Collapse all</Button>
          <Select
            style={{ width: 150 }}
            value={region}
            onChange={onRegion}
            options={[
              { label: "US (default)", value: "us" },
              { label: "UK", value: "uk" },
              { label: "Canada", value: "ca" },
              { label: "Australia", value: "au" },
              { label: "All regions", value: "all" },
            ]}
          />
        </Space>
      </div>

      {loading ? (
        <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
          {[0, 1, 2].map((i) => (
            <div key={i} style={{ height: 56, borderRadius: 16, background: "#f1f5f9" }} />
          ))}
        </div>
      ) : filtered.length === 0 ? (
        <Empty description="No catalogued sub-verticals" />
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
          {filtered.map((v) => {
            const open = openKeys.includes(v.vertical);
            return (
              <section
                key={v.vertical}
                style={{ border: "1px solid #e8ebf2", borderRadius: 16, background: "#fff", overflow: "hidden" }}
              >
                <div
                  role="button"
                  onClick={() => toggle(v.vertical)}
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 14,
                    padding: "14px 18px",
                    cursor: "pointer",
                    userSelect: "none",
                    background: open ? "#fafbff" : "#fff",
                  }}
                >
                  <RightOutlined
                    style={{
                      fontSize: 12,
                      color: "#94a3b8",
                      transform: open ? "rotate(90deg)" : "none",
                      transition: "transform .15s ease",
                    }}
                  />
                  <span style={{ fontSize: 15, fontWeight: 700, color: "#0f172a" }}>{v.vertical}</span>
                  <span
                    style={{
                      fontSize: 11,
                      fontWeight: 600,
                      color: "#64748b",
                      background: "#f1f5f9",
                      border: "1px solid #e2e8f0",
                      borderRadius: 999,
                      padding: "1px 9px",
                    }}
                  >
                    {v.sub_verticals.length}
                  </span>
                  <div style={{ flex: 1 }} />
                  <div style={{ width: 120, height: 3, borderRadius: 4, background: "#f1f5f9", overflow: "hidden" }}>
                    <div
                      style={{
                        height: "100%",
                        width: `${Math.max(4, (v.page_count / maxVertPages) * 100)}%`,
                        background: ACCENT,
                      }}
                    />
                  </div>
                  <span style={{ fontSize: 13, fontWeight: 600, color: "#0f172a", minWidth: 84, textAlign: "right" }}>
                    {fmt(v.page_count)} <span style={{ color: "#94a3b8", fontWeight: 400 }}>pages</span>
                  </span>
                  <span style={{ fontSize: 13, color: v.product_count ? "#475569" : "#cbd5e1", minWidth: 92, textAlign: "right" }}>
                    {fmt(v.product_count)} <span style={{ color: "#94a3b8", fontWeight: 400 }}>products</span>
                  </span>
                  <Tooltip title={`Export ${v.vertical} (${region.toUpperCase()})`}>
                    <a
                      href={buildExportUrl({ region, vertical: v.vertical })}
                      download
                      onClick={(e) => e.stopPropagation()}
                    >
                      <Button size="small" icon={<DownloadOutlined />} />
                    </a>
                  </Tooltip>
                </div>
                {open && (
                  <div style={{ padding: "0 18px 18px" }}>
                    {/* Vertical-level products-by-component breakdown. */}
                    {v.component_products && Object.keys(v.component_products).length > 0 && (
                      <div style={{ padding: "2px 0 12px" }}>
                        <ComponentBreakdown data={v.component_products} muted />
                      </div>
                    )}
                    <div
                      style={{
                        display: "grid",
                        gridTemplateColumns: "repeat(auto-fill, minmax(210px, 1fr))",
                        gap: 12,
                      }}
                    >
                      {v.sub_verticals.map((s) => (
                        <SubCard
                          key={s.sub_vertical}
                          sub={s}
                          onPick={() => onPick({ vertical: v.vertical, sub_vertical: s.sub_vertical })}
                        />
                      ))}
                    </div>
                  </div>
                )}
              </section>
            );
          })}
        </div>
      )}
    </>
  );
}

// ─── detail (page-first / product-first) ────────────────────────────────────────

function tagList(items: string[], color?: string, max = 6) {
  const shown = items.slice(0, max);
  const rest = items.slice(max);
  return (
    <Space size={4} wrap>
      {shown.map((t) => <Tag key={t} color={color} style={{ fontSize: 10, margin: 0 }}>{t}</Tag>)}
      {rest.length > 0 && (
        <Popover content={<div style={{ maxWidth: 260 }}><Space size={4} wrap>{rest.map((t) => <Tag key={t} style={{ fontSize: 10 }}>{t}</Tag>)}</Space></div>}>
          <Tag style={{ fontSize: 10, margin: 0 }}>+{rest.length}</Tag>
        </Popover>
      )}
    </Space>
  );
}

function Detail({
  scope, region, onBack, onRegion,
}: {
  scope: Scope;
  region: Region;
  onBack: () => void;
  onRegion: (r: Region) => void;
}) {
  const [view, setView] = React.useState<ViewMode>("pages");
  const [component, setComponent] = React.useState<string | undefined>();
  const [network, setNetwork] = React.useState<string | undefined>();
  const [networks, setNetworks] = React.useState<string[]>([]);
  const [pageRows, setPageRows] = React.useState<PageRow[]>([]);
  const [productRows, setProductRows] = React.useState<ProductRow[]>([]);
  const [total, setTotal] = React.useState(0);
  const [summary, setSummary] = React.useState<{ posts?: number; distinct_pids?: number; component_products?: ComponentProducts }>({});
  const [page, setPage] = React.useState(1);
  const [pageSize, setPageSize] = React.useState(100);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);

  const sp = scopeParams(scope);

  React.useEffect(() => {
    axios.get(`${API_BASE}/content-api/pages/facets`).then((r) => setNetworks(r.data.networks || [])).catch(() => {});
  }, []);

  React.useEffect(() => { setPage(1); }, [view, component, network, region]);

  function buildParams(extra?: Record<string, string | number>): string {
    const usp = new URLSearchParams();
    if (sp) Object.entries(sp).forEach(([k, v]) => usp.set(k, v));
    usp.set("region", region);
    if (component) usp.set("component", component);
    if (network) usp.set("network", network);
    if (extra) Object.entries(extra).forEach(([k, v]) => usp.set(k, String(v)));
    return usp.toString();
  }

  React.useEffect(() => {
    if (!sp) { setError("This grouping has no scope to query."); return; }
    let cancelled = false;
    setLoading(true);
    setError(null);
    const endpoint = view === "pages" ? "pages" : "products";
    axios
      .get(`${API_BASE}/content-api/pid-report/${endpoint}?${buildParams({ limit: pageSize, offset: (page - 1) * pageSize })}`)
      .then((res) => {
        if (cancelled) return;
        if (view === "pages") setPageRows(res.data.items || []);
        else setProductRows(res.data.items || []);
        setTotal(res.data.total || 0);
        setSummary(res.data.summary || {});
      })
      .catch((e) => {
        if (cancelled) return;
        setError(e?.response?.data?.detail || "Failed to load.");
      })
      .finally(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [view, component, network, region, page, pageSize, scope.sub_vertical, scope.vertical]);

  const exportUrl = `${API_BASE}/content-api/pid-report/export.csv?${buildParams()}`;

  const pageColumns: ColumnsType<PageRow> = [
    {
      title: "Page",
      key: "page",
      width: 320,
      render: (_: any, r) => (
        <Space direction="vertical" size={2}>
          <Link href={`/content/pages/${r.post_id}`} style={{ fontSize: 12, color: "#1d4ed8", fontWeight: 500 }}>
            {urlLabel(r.url)}
          </Link>
          <Space size={6} wrap>
            {r.page_type && <Tag color="blue" style={{ fontSize: 10 }}>{r.page_type}</Tag>}
            {r.sessions != null && <Text type="secondary" style={{ fontSize: 10 }}>{r.sessions.toLocaleString()} sessions</Text>}
          </Space>
        </Space>
      ),
    },
    {
      title: "Products / PIDs",
      key: "products",
      render: (_: any, r) => (
        r.products.length === 0
          ? <Text type="secondary">—</Text>
          : (
            <Popover
              content={
                <div style={{ maxWidth: 360, maxHeight: 320, overflow: "auto" }}>
                  {r.products.map((p) => (
                    <div key={p.pid} style={{ fontSize: 12, marginBottom: 2 }}>
                      <Text code>{p.pid}</Text> {p.product_name || p.brand_name || ""}
                    </div>
                  ))}
                </div>
              }
              title={`${r.products.length} products`}
            >
              <Space size={4} wrap>
                {r.products.slice(0, 4).map((p) => (
                  <Tag key={p.pid} style={{ fontSize: 10, margin: 0 }}>
                    {p.product_name || p.brand_name || p.pid}
                  </Tag>
                ))}
                {r.products.length > 4 && <Tag style={{ fontSize: 10, margin: 0 }}>+{r.products.length - 4}</Tag>}
              </Space>
            </Popover>
          )
      ),
    },
    {
      title: "Products",
      dataIndex: "product_count",
      key: "product_count",
      width: 90,
      sorter: (a, b) => a.product_count - b.product_count,
      render: (n: number) => <Text strong style={{ fontSize: 12 }}>{n}</Text>,
    },
    {
      title: "Components",
      key: "components",
      width: 240,
      render: (_: any, r) => tagList(r.component_types.map(componentLabel), "blue"),
    },
    {
      title: "Networks",
      key: "networks",
      width: 160,
      render: (_: any, r) => tagList(r.networks),
    },
  ];

  const productColumns: ColumnsType<ProductRow> = [
    {
      title: "Product",
      key: "product",
      width: 260,
      render: (_: any, r) => (
        <Space direction="vertical" size={0}>
          <Text style={{ fontSize: 12 }}>{r.product_name || "—"}</Text>
          {r.brand_name && <Text type="secondary" style={{ fontSize: 10 }}>{r.brand_name}</Text>}
        </Space>
      ),
    },
    {
      title: "PID",
      dataIndex: "pid",
      key: "pid",
      width: 130,
      render: (pid: string) => <Text copyable style={{ fontSize: 12, fontFamily: "monospace" }}>{pid}</Text>,
    },
    {
      title: "Components",
      key: "components",
      width: 240,
      render: (_: any, r) => tagList(r.component_types.map(componentLabel), "blue"),
    },
    {
      title: "Networks",
      key: "networks",
      width: 150,
      render: (_: any, r) => tagList(r.networks),
    },
    {
      title: "Pages",
      key: "pages",
      width: 90,
      sorter: (a, b) => a.page_count - b.page_count,
      render: (_: any, r) => (
        <Popover
          title={`${r.page_count} pages`}
          content={
            <div style={{ maxWidth: 420, maxHeight: 320, overflow: "auto" }}>
              {r.pages.map((p) => (
                <div key={p.post_id} style={{ fontSize: 12, marginBottom: 2 }}>
                  <Link href={`/content/pages/${p.post_id}`}>{urlLabel(p.url)}</Link>
                </div>
              ))}
            </div>
          }
        >
          <Tag color="blue" style={{ cursor: "pointer" }}>{r.page_count}</Tag>
        </Popover>
      ),
    },
  ];

  return (
    <>
      <Card size="small" className="cx-card" style={{ marginBottom: 12 }}>
        <Space direction="vertical" size={10} style={{ width: "100%" }}>
          <Space style={{ width: "100%", justifyContent: "space-between" }} wrap>
            <Space size={12} wrap>
              <Button icon={<ArrowLeftOutlined />} onClick={onBack}>All sub-verticals</Button>
              <Space direction="vertical" size={0}>
                <Text strong style={{ fontSize: 15 }}>{scope.sub_vertical}</Text>
                <Text type="secondary" style={{ fontSize: 12 }}>{scope.vertical}</Text>
              </Space>
              {summary.posts != null && <Statistic title="Pages" value={summary.posts} valueStyle={{ fontSize: 18 }} />}
              {summary.distinct_pids != null && <Statistic title="Products" value={summary.distinct_pids} valueStyle={{ fontSize: 18 }} />}
            </Space>
            <a href={exportUrl} download>
              <Button className="cx-btn-gradient" icon={<DownloadOutlined />}>Export CSV (full detail)</Button>
            </a>
          </Space>
          {summary.component_products && Object.keys(summary.component_products).length > 0 && (
            <Space size={8} align="center" wrap>
              <Text style={{ fontSize: 11, textTransform: "uppercase", letterSpacing: 0.5, color: "#94a3b8", fontWeight: 600 }}>
                Products by component
              </Text>
              <ComponentBreakdown data={summary.component_products} muted />
            </Space>
          )}
        </Space>
      </Card>

      <Card size="small" className="cx-card" style={{ marginBottom: 12 }}>
        <Space size={16} wrap>
          <Segmented
            value={view}
            onChange={(v) => setView(v as ViewMode)}
            options={[
              { label: "Page-first", value: "pages", icon: <FileTextOutlined /> },
              { label: "Product-first", value: "products", icon: <ShoppingOutlined /> },
            ]}
          />
          <Select
            allowClear placeholder="Component" style={{ width: 180 }}
            value={component} onChange={(v) => setComponent(v || undefined)}
            options={Object.entries(COMPONENT_LABELS).map(([v, l]) => ({ label: l, value: v }))}
          />
          <Select
            showSearch allowClear placeholder="Network" style={{ width: 180 }}
            value={network} onChange={(v) => setNetwork(v || undefined)}
            options={networks.map((n) => ({ label: n, value: n }))}
          />
          <Select
            style={{ width: 160 }} value={region} onChange={onRegion}
            options={[
              { label: "US (default)", value: "us" },
              { label: "UK", value: "uk" },
              { label: "Canada", value: "ca" },
              { label: "Australia", value: "au" },
              { label: "All regions", value: "all" },
            ]}
          />
        </Space>
      </Card>

      {error && <Alert type="error" showIcon message={error} style={{ marginBottom: 12 }} />}

      {view === "pages" ? (
        <Table<PageRow>
          rowKey="post_id"
          className="cx-card"
          columns={pageColumns}
          dataSource={pageRows}
          loading={loading}
          size="small"
          pagination={false}
        />
      ) : (
        <Table<ProductRow>
          rowKey="pid"
          className="cx-card"
          columns={productColumns}
          dataSource={productRows}
          loading={loading}
          size="small"
          pagination={false}
        />
      )}

      <div style={{ marginTop: 16, textAlign: "right" }}>
        <Pagination
          current={page}
          pageSize={pageSize}
          total={total}
          showSizeChanger
          pageSizeOptions={["50", "100", "200", "500"]}
          onChange={(p, ps) => { setPage(p); setPageSize(ps); }}
          showTotal={(t) => `${t} ${view === "pages" ? "pages" : "products"}`}
        />
      </div>
    </>
  );
}

// ─── page ───────────────────────────────────────────────────────────────────────

export default function PidReportPage() {
  const [scope, setScope] = React.useState<Scope | null>(null);
  const [region, setRegion] = React.useState<Region>("us");

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope cx-row-zebra" style={{ maxWidth: 1500, margin: "0 auto", padding: "28px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <div style={{ marginBottom: 16 }}>
          <Link href="/content" style={{ fontSize: 13, color: "#64748b" }}>
            <ArrowLeftOutlined /> Back to catalogue
          </Link>
        </div>

        <div className="cx-hero" style={{ padding: "22px 24px", marginBottom: 18 }}>
          <span className="cx-eyebrow">Reporting</span>
          <div style={{ display: "flex", justifyContent: "space-between", gap: 16, flexWrap: "wrap", alignItems: "flex-start", marginTop: 10 }}>
            <div>
              <h1 style={{ margin: 0, fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.05, color: "#0f172a" }}>
                PID <span className="cx-gradient-text">report</span>
              </h1>
              <Text style={{ color: "#64748b", fontSize: 13 }}>
                Per sub-vertical crawl of every SEO page mapped to the products / PIDs on it and the component each renders in.
              </Text>
            </div>
          </div>
        </div>

        {scope == null ? (
          <Overview region={region} onRegion={setRegion} onPick={setScope} />
        ) : (
          <Detail scope={scope} region={region} onRegion={setRegion} onBack={() => setScope(null)} />
        )}
      </div>
    </ConfigProvider>
  );
}
