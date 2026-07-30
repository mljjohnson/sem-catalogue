"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Alert, ConfigProvider, Empty, Input, Segmented, Space, Spin, Table, Tag,
  Tooltip, Typography,
} from "antd";
import { HighlightOutlined, SearchOutlined } from "@ant-design/icons";
import axios from "axios";
import Link from "next/link";

const { Text } = Typography;

// main.py mounts the mentions router twice — bare and under /sem-api (see the
// second include_router there) — so the frontend can reach it through the one
// API_BASE the proxy exposes in prod. Match the dashboard's pattern exactly;
// deriving a separate base by rewriting API_BASE breaks silently the moment
// NEXT_PUBLIC_API_URL changes shape.
const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

type Kind = "brand" | "product";
type Scope = "all" | "singletons" | "duplicates";
type Sort = "mentions" | "pages" | "name";

type Variant = { name: string; mentions: number; pages: number };

type Item = {
  name: string;
  mentions: number;
  pages: number;
  cluster_key: string;
  cluster_size: number;
  cluster_variants: Variant[];
  sample_surface: string | null;
  sample_snippet: string | null;
  sample_run_id: number | null;
  sample_url: string | null;
  brand_name: string | null;
};

type Response = {
  kind: Kind;
  scope: Scope;
  total: number;
  totals: {
    distinct: number;
    singletons: number;
    duplicate_clusters: number;
    duplicate_names: number;
  };
  items: Item[];
};

const PAGE_SIZE = 100;

// ─── snippet rendering ────────────────────────────────────────────────────────

/** Snippet with the matched surface emphasised, so you can see the name in the
 *  sentence that produced it rather than judging a bare string. */
function Snippet({ text, surface }: { text: string | null; surface: string | null }) {
  if (!text) return <Text type="secondary" style={{ fontSize: 12 }}>—</Text>;
  const idx = surface ? text.indexOf(surface) : -1;
  if (idx < 0 || !surface) {
    return <span style={{ fontSize: 12, color: "#475569" }}>{text}</span>;
  }
  return (
    <span style={{ fontSize: 12, color: "#475569" }}>
      {text.slice(0, idx)}
      <mark style={{ background: "#fed7aa", color: "#7c2d12", padding: "0 2px", borderRadius: 3 }}>
        {text.slice(idx, idx + surface.length)}
      </mark>
      {text.slice(idx + surface.length)}
    </span>
  );
}

// ─── page ─────────────────────────────────────────────────────────────────────

export default function CatalogueReviewPage() {
  const [kind, setKind] = useState<Kind>("brand");
  const [scope, setScope] = useState<Scope>("all");
  const [sort, setSort] = useState<Sort>("mentions");
  const [q, setQ] = useState("");
  const [debouncedQ, setDebouncedQ] = useState("");
  const [page, setPage] = useState(1);

  const [data, setData] = useState<Response | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const t = setTimeout(() => setDebouncedQ(q.trim()), 300);
    return () => clearTimeout(t);
  }, [q]);

  // Any filter change invalidates the current page number.
  useEffect(() => { setPage(1); }, [kind, scope, sort, debouncedQ]);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await axios.get<Response>(`${API_BASE}/mentions-api/catalogue`, {
        params: {
          kind, scope, sort,
          q: debouncedQ || undefined,
          limit: PAGE_SIZE,
          offset: (page - 1) * PAGE_SIZE,
        },
      });
      setData(res.data);
    } catch (e: any) {
      setError(e?.response?.data?.detail || e?.message || "failed to load catalogue");
    } finally {
      setLoading(false);
    }
  }, [kind, scope, sort, debouncedQ, page]);

  useEffect(() => { load(); }, [load]);

  const totals = data?.totals;

  const columns = useMemo(() => [
    {
      title: kind === "brand" ? "Brand" : "Product",
      dataIndex: "name",
      key: "name",
      width: 300,
      render: (name: string, row: Item) => (
        <div>
          <div style={{ fontWeight: 600, fontSize: 13 }}>{name}</div>
          {row.brand_name && (
            <Text type="secondary" style={{ fontSize: 11.5 }}>{row.brand_name}</Text>
          )}
          {row.cluster_size > 1 && (
            <div style={{ marginTop: 4 }}>
              <Tooltip title="These names collapse to the same thing — spelling/casing/punctuation variants. Pick one canonical form.">
                <Tag color="orange" style={{ fontSize: 10.5, marginInlineEnd: 4 }}>
                  {row.cluster_size} variants
                </Tag>
              </Tooltip>
              {row.cluster_variants
                .filter((v) => v.name !== name)
                .map((v) => (
                  <Tag key={v.name} style={{ fontSize: 10.5, marginTop: 2 }}>
                    {v.name} · {v.mentions}
                  </Tag>
                ))}
            </div>
          )}
        </div>
      ),
    },
    {
      title: "Mentions",
      dataIndex: "mentions",
      key: "mentions",
      width: 90,
      align: "right" as const,
      render: (n: number) => <Text style={{ fontSize: 12.5 }}>{n.toLocaleString()}</Text>,
    },
    {
      title: "Pages",
      dataIndex: "pages",
      key: "pages",
      width: 80,
      align: "right" as const,
      render: (n: number) => (
        <Tooltip title={n === 1 ? "Seen on a single page — the junk frontier" : undefined}>
          <Text style={{ fontSize: 12.5, color: n === 1 ? "#b45309" : undefined }}>{n}</Text>
        </Tooltip>
      ),
    },
    {
      title: "Evidence",
      key: "evidence",
      render: (_: unknown, row: Item) => (
        <div>
          <Snippet text={row.sample_snippet} surface={row.sample_surface} />
          {row.sample_run_id != null && (
            <div style={{ marginTop: 4 }}>
              <Link
                href={`/content/mentions/highlight/${row.sample_run_id}`}
                target="_blank"
                style={{ fontSize: 11.5 }}
              >
                <HighlightOutlined /> view on page
              </Link>
              {row.sample_url && (
                <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                  {row.sample_url.replace(/^https?:\/\/www\.forbes\.com/, "")}
                </Text>
              )}
            </div>
          )}
        </div>
      ),
    },
  ], [kind]);

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
      <div
        className="cx-scope cx-ember cx-row-zebra"
        style={{ maxWidth: 1500, margin: "0 auto", padding: "28px 24px 48px" }}
      >
        <div className="cx-hero" style={{ padding: "20px 24px", marginBottom: 18 }}>
          <span className="cx-eyebrow">Mentions</span>
          <h1 style={{ margin: "10px 0 2px", fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.2 }}>
            Catalogue <span className="cx-gradient-text">Review</span>
          </h1>
          <Text style={{ fontSize: 13, color: "#64748b" }}>
            Every distinct brand and product name the extractor has asserted, with the
            evidence behind it. <Link href="/mentions">Back to coverage dashboard</Link>
          </Text>
        </div>

        {/* ── toolbar ── */}
        <div style={{ display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap", marginBottom: 14 }}>
          <Segmented
            value={kind}
            onChange={(v) => setKind(v as Kind)}
            options={[{ label: "Brands", value: "brand" }, { label: "Products", value: "product" }]}
          />
          <Tooltip title="Duplicates = the same name spelled two ways (mechanical fix). Singletons = seen on exactly one page, where most junk lives (needs judgement).">
            <Segmented
              value={scope}
              onChange={(v) => setScope(v as Scope)}
              options={[
                { label: "All", value: "all" },
                { label: "Singletons", value: "singletons" },
                { label: "Duplicates", value: "duplicates" },
              ]}
            />
          </Tooltip>
          <Segmented
            value={sort}
            onChange={(v) => setSort(v as Sort)}
            options={[
              { label: "By mentions", value: "mentions" },
              { label: "By pages", value: "pages" },
              { label: "A–Z", value: "name" },
            ]}
          />
          <Input
            allowClear
            prefix={<SearchOutlined />}
            placeholder="Search names…"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            style={{ width: 240 }}
          />
        </div>

        {/* ── the shape of the review job ── */}
        {totals && (
          <div style={{ display: "flex", gap: 10, flexWrap: "wrap", marginBottom: 16 }}>
            <Stat label="Distinct names" value={totals.distinct} />
            <Stat
              label="On one page only"
              value={totals.singletons}
              hint={`${Math.round((100 * totals.singletons) / Math.max(totals.distinct, 1))}% — where junk concentrates`}
              tone="warn"
            />
            <Stat
              label="Duplicate clusters"
              value={totals.duplicate_clusters}
              hint={`${totals.duplicate_names} names to merge`}
              tone="warn"
            />
          </div>
        )}

        {error && <Alert type="error" showIcon message={error} style={{ marginBottom: 14 }} />}

        {loading && !data ? (
          <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>
        ) : data && data.items.length === 0 ? (
          <Empty description="No names match this filter" />
        ) : (
          <Table<Item>
            rowKey="name"
            size="small"
            loading={loading}
            dataSource={data?.items || []}
            columns={columns}
            pagination={{
              current: page,
              pageSize: PAGE_SIZE,
              total: data?.total || 0,
              showSizeChanger: false,
              showTotal: (t) => `${t.toLocaleString()} names`,
              onChange: (p) => setPage(p),
            }}
          />
        )}
      </div>
    </ConfigProvider>
  );
}

function Stat({
  label, value, hint, tone,
}: { label: string; value: number; hint?: string; tone?: "warn" }) {
  return (
    <div
      style={{
        padding: "10px 14px",
        borderRadius: 12,
        background: tone === "warn" ? "#fff7f2" : "#f8fafc",
        border: `1px solid ${tone === "warn" ? "#fde3d3" : "#e2e8f0"}`,
        minWidth: 150,
      }}
    >
      <div style={{ fontSize: 20, fontWeight: 700, lineHeight: 1.1 }}>
        {value.toLocaleString()}
      </div>
      <div style={{ fontSize: 11.5, color: "#64748b" }}>{label}</div>
      {hint && <div style={{ fontSize: 10.5, color: "#b45309", marginTop: 2 }}>{hint}</div>}
    </div>
  );
}
