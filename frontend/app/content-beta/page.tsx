"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  Pagination, ConfigProvider, Popover, Divider, Checkbox,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  SearchOutlined, ExportOutlined, AppstoreOutlined, TableOutlined,
  ThunderboltOutlined, BulbOutlined, BuildOutlined, VerticalAlignTopOutlined,
  CreditCardOutlined, LinkOutlined, ExperimentOutlined,
} from "@ant-design/icons";

const { Text, Title } = Typography;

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
  run_id: number | null;
  run_at: string | null;
  cards_returned: number;
  card_type_counts: Record<string, number>;
};

type Facets = { verticals: string[]; primary_categories: string[]; page_types: string[] };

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
  limit: number;
  offset: number;
};

// ─── widget colour palette (kept in sync with /content-beta/runs) ────────────

const WIDGET_LABELS: Record<string, { label: string; color: string; bg: string; border: string; icon: React.ReactNode }> = {
  product_card:    { label: "Product Card",   color: "#16a34a", bg: "#f0fdf4", border: "#bbf7d0", icon: <AppstoreOutlined /> },
  table_widget:    { label: "Tables",         color: "#2563eb", bg: "#eff6ff", border: "#bfdbfe", icon: <TableOutlined /> },
  carousel_card:   { label: "Carousel",       color: "#7c3aed", bg: "#f5f3ff", border: "#ddd6fe", icon: <ThunderboltOutlined /> },
  fpo:             { label: "FPO",            color: "#d97706", bg: "#fffbeb", border: "#fde68a", icon: <BulbOutlined /> },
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

// ─── helpers ─────────────────────────────────────────────────────────────────

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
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
  if (filters.component_filters && filters.component_filters.length) {
    usp.set("component_filters", filters.component_filters.join(","));
  }
  usp.set("limit", String(filters.limit));
  usp.set("offset", String(filters.offset));
  return usp.toString();
}

// ─── main page ───────────────────────────────────────────────────────────────

const DEFAULT_COMPONENTS = COMPONENT_OPTIONS.map((o) => o.value);

export default function ContentBetaPagesPage() {
  const [filters, setFilters] = React.useState<Filters>({
    region: "us",
    limit: 50,
    offset: 0,
    component_filters: DEFAULT_COMPONENTS,
  });
  const [pages, setPages] = React.useState<Page[]>([]);
  const [total, setTotal] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  const [facets, setFacets] = React.useState<Facets>({ verticals: [], primary_categories: [], page_types: [] });

  const setFilter = React.useCallback((patch: Partial<Filters>) => {
    setFilters((f) => ({ ...f, ...patch, offset: patch.offset !== undefined ? patch.offset : 0 }));
  }, []);

  React.useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      try {
        const res = await axios.get(`${API_BASE}/content-beta-api/pages?${buildQS(filters)}`);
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
    axios.get(`${API_BASE}/content-beta-api/pages/facets`).then((r) => setFacets(r.data)).catch(() => {});
  }, []);

  const columns: ColumnsType<Page> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space direction="vertical" size={2} style={{ width: "100%" }}>
          <Link href={`/content-beta/pages/${r.page_id}`} style={{ fontSize: 12, color: "#1677ff", fontWeight: 500 }}>
            {urlLabel(u)}
          </Link>
          <Space size={6} wrap>
            {r.vertical && <Tag style={{ fontSize: 10 }} color="default">{r.vertical}</Tag>}
            {r.primary_category && <Tag style={{ fontSize: 10 }} color="default">{r.primary_category}</Tag>}
            {r.page_type && <Tag style={{ fontSize: 10 }} color="blue">{r.page_type}</Tag>}
            {r.team && <Tag style={{ fontSize: 10 }} color="default">{r.team}</Tag>}
          </Space>
        </Space>
      ),
    },
    {
      title: "Widgets",
      key: "widgets",
      width: 380,
      render: (_: any, r) => (
        <Space size={4} wrap>
          {WIDGET_ORDER.map((t) => {
            const n = r.card_type_counts[t];
            if (!n) return null;
            const cfg = WIDGET_LABELS[t];
            return (
              <Tooltip key={t} title={cfg?.label || t}>
                <Tag style={{
                  fontSize: 10, margin: 0, padding: "0 6px", lineHeight: "18px",
                  background: cfg?.bg, borderColor: cfg?.border, color: cfg?.color,
                  display: "inline-flex", alignItems: "center", gap: 3, fontWeight: 600,
                }}>
                  {cfg?.icon} {n}
                </Tag>
              </Tooltip>
            );
          })}
        </Space>
      ),
    },
    {
      title: "Cards",
      dataIndex: "cards_returned",
      key: "cards_returned",
      width: 80,
      sorter: (a, b) => a.cards_returned - b.cards_returned,
      render: (n: number) => <Text style={{ fontSize: 12 }}>{n}</Text>,
    },
    {
      title: "Last extraction",
      key: "run_at",
      width: 150,
      render: (_: any, r) => (
        <Space direction="vertical" size={0}>
          <Text style={{ fontSize: 11 }}>{r.run_at ? new Date(r.run_at).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "2-digit" }) : "—"}</Text>
          {r.run_id && (
            <a href={`/catalogue/content-beta/runs?run=${r.run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 10, color: "#6366f1" }}>
              <ExperimentOutlined /> Run #{r.run_id} ↗
            </a>
          )}
        </Space>
      ),
    },
  ];

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="pages" />

        <div style={{ marginBottom: 12 }}>
          <Title level={3} style={{ margin: 0 }}>Content pages</Title>
          <Text type="secondary">Pages from Airtable with their latest beta extraction.</Text>
          <div className="title-accent" style={{ marginTop: 8 }} />
        </div>

        {/* Filters */}
        <Card
          size="small"
          className="elevate fade-in"
          style={{ marginBottom: 12 }}
          title={
            <Space style={{ width: "100%", justifyContent: "space-between" }}>
              <Space size={12} align="center">
                <span>Filters</span>
                <Text type="secondary" style={{ fontWeight: 400, fontSize: 13 }}>
                  Showing {Math.min(filters.offset + 1, total)}–{Math.min(filters.offset + filters.limit, total)} of {total} pages
                </Text>
              </Space>
            </Space>
          }
        >
          <div style={{ display: "grid", gridTemplateColumns: "repeat(12, 1fr)", gap: 12 }}>
            <div style={{ gridColumn: "span 4" }}>
              <Input.Search
                allowClear
                placeholder="Filter by URL"
                defaultValue={filters.search}
                onSearch={(v) => setFilter({ search: v || undefined })}
                enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Vertical"
                style={{ width: "100%" }}
                value={filters.vertical}
                onChange={(v) => setFilter({ vertical: v || undefined })}
                options={facets.verticals.map((v) => ({ label: v, value: v }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Category"
                style={{ width: "100%" }}
                value={filters.primary_category}
                onChange={(v) => setFilter({ primary_category: v || undefined })}
                options={facets.primary_categories.map((c) => ({ label: c, value: c }))}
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
            <div style={{ gridColumn: "span 2" }}>
              <Select
                style={{ width: "100%" }}
                value={filters.region}
                onChange={(v) => setFilter({ region: v as Region })}
                options={[
                  { label: "US (default)", value: "us" },
                  { label: "UK", value: "uk" },
                  { label: "Canada", value: "ca" },
                  { label: "Australia", value: "au" },
                  { label: "All regions", value: "all" },
                ]}
              />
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
              <ComponentFilter
                value={filters.component_filters || []}
                onChange={(v) => setFilter({ component_filters: v })}
              />
            </div>
            <div style={{ gridColumn: "span 3" }} />
          </div>
        </Card>

        <Card size="small" className="elevate fade-in" styles={{ body: { padding: 0 } }}>
          {loading && <div className="loading-bar" />}
          <Table<Page>
            dataSource={pages}
            columns={columns}
            rowKey={(r) => r.page_id}
            pagination={false}
            size="small"
            loading={loading}
          />
          <div style={{ padding: "12px 16px", display: "flex", justifyContent: "flex-end" }}>
            <Pagination
              current={Math.floor(filters.offset / filters.limit) + 1}
              pageSize={filters.limit}
              total={total}
              onChange={(p, ps) => setFilter({ offset: (p - 1) * ps, limit: ps })}
              showSizeChanger
              size="small"
            />
          </div>
        </Card>
      </div>
    </ConfigProvider>
  );
}

// ─── nav bar shared across content-beta pages ────────────────────────────────

export function NavBar({ active }: { active: "pages" | "todo" | "runs" | "batch" | "history" }) {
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
      {item("pages", "/content-beta", "Pages")}
      {item("todo", "/content-beta/todo", "To Do")}
      {item("runs", "/content-beta/runs", "Runs")}
      {item("batch", "/content-beta/batch", "Batch validate")}
      {item("history", "/content-beta/history", "Validation history")}
    </div>
  );
}
