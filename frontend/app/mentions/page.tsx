"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Alert, Button, Card, Checkbox, Col, ConfigProvider, Empty, Input, Row, Segmented,
  Space, Table, Tag, Tooltip, Typography, message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ArrowLeftOutlined, ExportOutlined, HighlightOutlined, LinkOutlined,
  PlayCircleOutlined, ReloadOutlined, RightOutlined,
} from "@ant-design/icons";
import Link from "next/link";
import axios from "axios";

const { Text } = Typography;
const { TextArea } = Input;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

type MentionRow = {
  id?: number;
  kind: "brand" | "product";
  brand_name: string | null;
  product_name: string | null;
  item_id: string | null;
  surface_text: string | null;
  seg_idx: number | null;
  char_start: number | null;
  snippet: string | null;
  block_type: string | null;
  container_type: string | null;
  container_title: string | null;
  heading_context: string | null;
  link_url: string | null;
  link_type: string | null;
  match_method: "lexicon" | "link" | "llm";
  confidence: string | null;
};

type BrandAgg = {
  brand_name: string;
  mentions: number;
  products: string[];
  methods: string[];
  linked: number;
};

type RunSummary = {
  id: number;
  url: string;
  status: string;
  source: string | null;
  created_at: string | null;
  duration_ms: number | null;
  mention_count: number;
  mentions_lexicon: number | null;
  mentions_llm: number | null;
  segments_out: number | null;
  error?: string | null;
};

type RunDetail = RunSummary & {
  debug?: Record<string, unknown>;
  mentions: MentionRow[];
  brands: BrandAgg[];
};

type QueueItem = { url: string; state: "pending" | "running" | "done" | "failed"; note?: string };

// ─── helpers ──────────────────────────────────────────────────────────────────

const METHOD_COLOR: Record<string, string> = { lexicon: "green", link: "blue", llm: "purple" };
// Dot colours for the de-pilled Methods column (hex, not AntD palette names).
const METHOD_DOT: Record<string, string> = { lexicon: "#16a34a", link: "#2563eb", llm: "#9333ea" };
const CONTAINER_COLOR: Record<string, string> = {
  body: "default", card: "gold", faq: "cyan", methodology: "geekblue", table: "magenta",
  ask_the_expert: "orange", article_section: "default", accordion: "volcano",
};

function shortUrl(url: string): string {
  try {
    const u = new URL(url);
    return u.pathname.length > 1 ? u.pathname : u.hostname;
  } catch {
    return url;
  }
}

function mentionKey(r: MentionRow): string {
  return String(r.id ?? `${r.seg_idx}-${r.char_start}-${r.surface_text}`);
}

// ─── page ─────────────────────────────────────────────────────────────────────

export default function MentionsPage() {
  // Hook-based message so it picks up the ConfigProvider theme (the static
  // `message.*` API throws the "Static function can not consume context"
  // console warning and renders unthemed).
  const [msg, msgContextHolder] = message.useMessage();
  const [urlText, setUrlText] = useState("");
  const [useLlm, setUseLlm] = useState(true);
  const [forceLive, setForceLive] = useState(false);
  const [queue, setQueue] = useState<QueueItem[]>([]);
  const [running, setRunning] = useState(false);

  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [runsLoading, setRunsLoading] = useState(false);
  const [detail, setDetail] = useState<RunDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  // Overview-first UI: brands overview → click a brand → drill-down.
  const [view, setView] = useState<"overview" | "all">("overview");
  const [selectedBrand, setSelectedBrand] = useState<string | null>(null);

  const loadRuns = useCallback(async () => {
    setRunsLoading(true);
    try {
      const res = await axios.get(`${API_BASE}/mentions-api/runs`, { params: { limit: 50 } });
      setRuns(res.data.runs || []);
    } catch {
      msg.error("Failed to load recent runs");
    } finally {
      setRunsLoading(false);
    }
  }, [msg]);

  useEffect(() => {
    loadRuns();
  }, [loadRuns]);

  const showDetail = useCallback((d: RunDetail) => {
    setDetail(d);
    setSelectedBrand(null);
    setView("overview");
  }, []);

  const loadDetail = useCallback(
    async (runId: number) => {
      setDetailLoading(true);
      try {
        const res = await axios.get(`${API_BASE}/mentions-api/runs/${runId}`);
        showDetail(res.data);
      } catch {
        msg.error(`Failed to load run ${runId}`);
      } finally {
        setDetailLoading(false);
      }
    },
    [showDetail, msg],
  );

  const runExtraction = useCallback(async () => {
    const urls = urlText
      .split(/\s+/)
      .map((u) => u.trim())
      .filter((u) => u.startsWith("http"));
    if (!urls.length) {
      msg.warning("Enter at least one http(s) URL");
      return;
    }
    setRunning(true);
    setQueue(urls.map((url) => ({ url, state: "pending" })));

    // Sequential on purpose: Scrapy parse + optional LLM sweep are heavy, and
    // this is a dev/testing surface, not the 15k-page batch path.
    for (let i = 0; i < urls.length; i++) {
      setQueue((q) => q.map((it, j) => (j === i ? { ...it, state: "running" } : it)));
      try {
        const res = await axios.post(
          `${API_BASE}/mentions-api/extract`,
          { url: urls[i], use_llm: useLlm, force_live: forceLive },
          { timeout: 600_000 },
        );
        const d: RunDetail = res.data;
        const failed = d.status === "failed";
        setQueue((q) =>
          q.map((it, j) =>
            j === i
              ? {
                  ...it,
                  state: failed ? "failed" : "done",
                  note: failed
                    ? d.error || "failed"
                    : `${d.mention_count} mentions in ${((d.duration_ms || 0) / 1000).toFixed(1)}s`,
                }
              : it,
          ),
        );
        if (!failed) showDetail(d);
      } catch (e: unknown) {
        const err = e as { response?: { data?: { detail?: string } }; message?: string };
        const msg = err?.response?.data?.detail || err?.message || String(e);
        setQueue((q) => q.map((it, j) => (j === i ? { ...it, state: "failed", note: msg } : it)));
      }
    }
    setRunning(false);
    loadRuns();
  }, [urlText, useLlm, forceLive, loadRuns, showDetail, msg]);

  // ─── derived data for the drill-down ────────────────────────────────────────

  const brandMentions = useMemo<MentionRow[]>(() => {
    if (!detail || !selectedBrand) return [];
    return (detail.mentions || []).filter((m) => (m.brand_name || "(unknown)") === selectedBrand);
  }, [detail, selectedBrand]);

  const brandProductCounts = useMemo<{ name: string; count: number }[]>(() => {
    const counts = new Map<string, number>();
    for (const m of brandMentions) {
      if (m.kind === "product" && m.product_name) {
        counts.set(m.product_name, (counts.get(m.product_name) || 0) + 1);
      }
    }
    return Array.from(counts, ([name, count]) => ({ name, count })).sort((a, b) => b.count - a.count);
  }, [brandMentions]);

  const brandLinks = useMemo(() => brandMentions.filter((m) => m.link_url), [brandMentions]);

  // ─── tables ─────────────────────────────────────────────────────────────────

  const runColumns: ColumnsType<RunSummary> = useMemo(
    () => [
      { title: "#", dataIndex: "id", width: 60 },
      {
        title: "URL",
        dataIndex: "url",
        ellipsis: true,
        render: (url: string) => (
          <Tooltip title={url}>
            <Text style={{ fontSize: 12 }}>{shortUrl(url)}</Text>
          </Tooltip>
        ),
      },
      {
        title: "Status",
        dataIndex: "status",
        width: 90,
        render: (s: string) => <Tag color={s === "complete" ? "green" : "red"}>{s}</Tag>,
      },
      { title: "Mentions", dataIndex: "mention_count", width: 90, align: "right" as const },
      {
        title: "Time",
        dataIndex: "duration_ms",
        width: 80,
        align: "right" as const,
        render: (ms: number | null) => (ms != null ? `${(ms / 1000).toFixed(1)}s` : "–"),
      },
    ],
    [],
  );

  const brandColumns: ColumnsType<BrandAgg> = useMemo(
    () => [
      {
        title: "Brand",
        dataIndex: "brand_name",
        sorter: (a: BrandAgg, b: BrandAgg) => a.brand_name.localeCompare(b.brand_name),
        render: (v: string) => <Text strong>{v}</Text>,
      },
      {
        title: "Mentions",
        dataIndex: "mentions",
        width: 92,
        align: "right" as const,
        defaultSortOrder: "descend" as const,
        sorter: (a: BrandAgg, b: BrandAgg) => a.mentions - b.mentions,
        render: (n: number) => <Text strong>{n}</Text>,
      },
      {
        title: "Products mentioned",
        dataIndex: "products",
        render: (products: string[]) =>
          products.length ? (
            <Space wrap size={[4, 4]}>
              {products.slice(0, 3).map((p) => (
                <Tag key={p} style={{ marginInlineEnd: 0, fontSize: 11.5 }}>{p}</Tag>
              ))}
              {products.length > 3 && (
                <Tooltip title={products.slice(3).join(", ")}>
                  <Tag style={{ marginInlineEnd: 0, fontSize: 11.5 }}>+{products.length - 3}</Tag>
                </Tooltip>
              )}
            </Space>
          ) : (
            <Text type="secondary" style={{ fontSize: 12 }}>brand only</Text>
          ),
      },
      {
        title: "Linked",
        dataIndex: "linked",
        width: 84,
        align: "right" as const,
        sorter: (a: BrandAgg, b: BrandAgg) => a.linked - b.linked,
        render: (n: number, r: BrandAgg) =>
          n > 0 ? (
            <Text style={{ fontSize: 12.5, color: "#475569" }}>
              <LinkOutlined style={{ marginRight: 4, color: "#94a3b8" }} />
              {n}/{r.mentions}
            </Text>
          ) : (
            <Text type="secondary">–</Text>
          ),
      },
      {
        title: "Found via",
        dataIndex: "methods",
        width: 150,
        render: (methods: string[]) => (
          <Space size={10}>
            {methods.map((m) => (
              <span key={m} style={{ fontSize: 12, color: "#475569", display: "inline-flex", alignItems: "center", gap: 5 }}>
                <span style={{ width: 7, height: 7, borderRadius: 999, background: METHOD_DOT[m] || "#94a3b8", display: "inline-block" }} />
                {m}
              </span>
            ))}
          </Space>
        ),
      },
      { title: "", width: 36, render: () => <RightOutlined style={{ color: "#cbd5e1", fontSize: 11 }} /> },
    ],
    [],
  );

  const mentionColumns: ColumnsType<MentionRow> = useMemo(
    () => [
      {
        title: "Brand",
        dataIndex: "brand_name",
        width: 170,
        sorter: (a: MentionRow, b: MentionRow) =>
          (a.brand_name || "").localeCompare(b.brand_name || ""),
        render: (v: string | null) => v || <Text type="secondary">?</Text>,
      },
      {
        title: "Product",
        dataIndex: "product_name",
        width: 210,
        ellipsis: true,
        render: (v: string | null, r: MentionRow) =>
          r.kind === "product" && v ? v : <Text type="secondary">–</Text>,
      },
      {
        title: "Surface text",
        dataIndex: "surface_text",
        ellipsis: true,
        render: (v: string | null, r: MentionRow) => (
          <Tooltip title={r.snippet || undefined} styles={{ root: { maxWidth: 520 } }}>
            <Text code style={{ fontSize: 12 }}>{v}</Text>
          </Tooltip>
        ),
      },
      {
        title: "Where",
        width: 125,
        filters: Object.keys(CONTAINER_COLOR).map((c) => ({ text: c, value: c })),
        onFilter: (v, r) => r.container_type === v,
        render: (_: unknown, r: MentionRow) => (
          <Tooltip title={r.container_title || undefined}>
            <Tag color={CONTAINER_COLOR[r.container_type || "body"] || "default"}>
              {r.container_type || "body"}
            </Tag>
          </Tooltip>
        ),
      },
      {
        title: "Section",
        dataIndex: "heading_context",
        width: 190,
        ellipsis: true,
        render: (v: string | null) => <Text type="secondary" style={{ fontSize: 12 }}>{v}</Text>,
      },
      {
        title: "Method",
        dataIndex: "match_method",
        width: 95,
        filters: ["lexicon", "link", "llm"].map((m) => ({ text: m, value: m })),
        onFilter: (v, r) => r.match_method === v,
        render: (m: string) => <Tag color={METHOD_COLOR[m] || "default"}>{m}</Tag>,
      },
      {
        title: "Conf",
        dataIndex: "confidence",
        width: 78,
        render: (c: string | null) =>
          c ? <Tag color={c === "high" ? "green" : c === "medium" ? "orange" : "red"}>{c}</Tag> : null,
      },
      {
        title: "Link",
        width: 56,
        align: "center" as const,
        render: (_: unknown, r: MentionRow) =>
          r.link_url ? (
            <Tooltip title={`${r.link_type}: ${r.link_url}`}>
              <a
                href={r.link_url.startsWith("http") ? r.link_url : undefined}
                target="_blank"
                rel="noreferrer"
              >
                {r.link_type === "external" ? <ExportOutlined /> : <LinkOutlined />}
              </a>
            </Tooltip>
          ) : null,
      },
    ],
    [],
  );

  // Drill-down table: brand column is redundant there.
  const brandMentionColumns = useMemo(
    () => mentionColumns.filter((c) => c.title !== "Brand"),
    [mentionColumns],
  );

  const debug = (detail?.debug || {}) as Record<string, unknown>;

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
    {msgContextHolder}
    <div className="cx-scope cx-ember cx-row-zebra" style={{ maxWidth: 1500, margin: "0 auto", padding: "28px 24px 48px" }}>
      <div className="cx-hero" style={{ padding: "20px 24px", marginBottom: 18 }}>
        <span className="cx-eyebrow">Mentions</span>
        <h1 style={{ margin: "10px 0 2px", fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.2 }}>
          Editorial <span className="cx-gradient-text">Mentions</span>
        </h1>
        <Text style={{ fontSize: 13, color: "#64748b" }}>
          Brand &amp; product mentions in editorial content — Scrapy segments → lexicon + links + LLM sweep.
        </Text>
      </div>

      <Row gutter={16}>
        {/* ── left: input + recent runs ── */}
        <Col xs={24} lg={8}>
          <Card size="small" className="cx-card" title="Extract pages" style={{ marginBottom: 16 }}>
            <TextArea
              rows={5}
              placeholder={"One URL per line, e.g.\nhttps://www.forbes.com/advisor/credit-cards/best/travel/"}
              value={urlText}
              onChange={(e) => setUrlText(e.target.value)}
              disabled={running}
            />
            <Space style={{ marginTop: 10 }} wrap>
              <Checkbox checked={useLlm} onChange={(e) => setUseLlm(e.target.checked)} disabled={running}>
                LLM sweep (pass C)
              </Checkbox>
              <Checkbox checked={forceLive} onChange={(e) => setForceLive(e.target.checked)} disabled={running}>
                Force live fetch
              </Checkbox>
            </Space>
            <div style={{ marginTop: 10 }}>
              <Button
                className="cx-btn-gradient"
                icon={<PlayCircleOutlined />}
                onClick={runExtraction}
                loading={running}
                block
              >
                {running ? "Extracting…" : "Extract mentions"}
              </Button>
            </div>
            {queue.length > 0 && (
              <div style={{ marginTop: 12 }}>
                {queue.map((it, i) => (
                  <div key={i} style={{ fontSize: 12, marginBottom: 4, display: "flex", gap: 6 }}>
                    <Tag
                      color={
                        it.state === "done" ? "green" : it.state === "failed" ? "red"
                        : it.state === "running" ? "blue" : "default"
                      }
                      style={{ minWidth: 64, textAlign: "center" }}
                    >
                      {it.state}
                    </Tag>
                    <Text ellipsis style={{ flex: 1 }} title={it.url}>{shortUrl(it.url)}</Text>
                    {it.note && <Text type="secondary">{it.note}</Text>}
                  </div>
                ))}
              </div>
            )}
          </Card>

          <Card
            size="small"
            className="cx-card"
            title="Recent runs"
            extra={<Button size="small" icon={<ReloadOutlined />} onClick={loadRuns} loading={runsLoading} />}
          >
            {runsLoading && <div className="cx-loading" style={{ marginBottom: 8 }} />}
            <Table<RunSummary>
              rowKey="id"
              size="small"
              columns={runColumns}
              dataSource={runs}
              pagination={{ pageSize: 10, size: "small" }}
              onRow={(r: RunSummary) => ({ onClick: () => loadDetail(r.id), style: { cursor: "pointer" } })}
              rowClassName={(r: RunSummary) =>
                detail && r.id === detail.id ? "ant-table-row-selected" : ""
              }
            />
          </Card>
        </Col>

        {/* ── right: run detail ── */}
        <Col xs={24} lg={16}>
          {detailLoading ? (
            <Card className="cx-card"><div className="cx-loading" /></Card>
          ) : !detail ? (
            <Card className="cx-card">
              <Empty description="Run an extraction or pick a recent run to see mentions" />
            </Card>
          ) : (
            <>
              <Card size="small" className="cx-card" style={{ marginBottom: 16 }}>
                <div style={{ display: "flex", justifyContent: "space-between", gap: 12, flexWrap: "wrap", alignItems: "flex-start" }}>
                  <div style={{ minWidth: 0 }}>
                    <div style={{ fontSize: 11.5, color: "#94a3b8", fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.04em", marginBottom: 2 }}>
                      Run #{detail.id}
                      <span style={{ margin: "0 6px" }}>·</span>
                      <span style={{ color: detail.status === "complete" ? "#16a34a" : "#dc2626" }}>{detail.status}</span>
                      {detail.source && (
                        <>
                          <span style={{ margin: "0 6px" }}>·</span>
                          {detail.source}
                        </>
                      )}
                      {detail.duration_ms != null && (
                        <>
                          <span style={{ margin: "0 6px" }}>·</span>
                          {(detail.duration_ms / 1000).toFixed(1)}s
                        </>
                      )}
                    </div>
                    <a href={detail.url} target="_blank" rel="noreferrer" style={{ fontSize: 15, fontWeight: 700, color: "#0f172a" }}>
                      {shortUrl(detail.url)} <ExportOutlined style={{ fontSize: 12, color: "#94a3b8" }} />
                    </a>
                  </div>
                  {detail.status === "complete" && detail.mention_count > 0 && (
                    <Link href={`/mentions/highlight/${detail.id}`} target="_blank">
                      <Button className="cx-btn-gradient" size="small" icon={<HighlightOutlined />}>
                        Highlight on page
                      </Button>
                    </Link>
                  )}
                </div>
                {detail.error && <Alert type="error" showIcon message={detail.error} style={{ marginTop: 10 }} />}
                {typeof debug.llm_error === "string" && (
                  <Alert type="warning" showIcon message={`LLM sweep failed: ${debug.llm_error}`} style={{ marginTop: 10 }} />
                )}
                <div style={{ display: "flex", gap: 0, marginTop: 12, flexWrap: "wrap", alignItems: "baseline" }}>
                  {[
                    { v: detail.brands?.length ?? 0, l: "brands" },
                    { v: detail.mention_count, l: "mentions" },
                    { v: detail.mentions_lexicon ?? 0, l: "lexicon" },
                    { v: detail.mentions_llm ?? 0, l: "LLM extra" },
                    { v: (debug.links_external as number) ?? 0, l: "ext. links" },
                  ].map((s, i) => (
                    <React.Fragment key={s.l}>
                      {i > 0 && <span style={{ margin: "0 12px", color: "#e2e8f0" }}>|</span>}
                      <span style={{ whiteSpace: "nowrap" }}>
                        <Text strong style={{ fontSize: 15 }}>{s.v}</Text>
                        <Text type="secondary" style={{ fontSize: 12, marginLeft: 5 }}>{s.l}</Text>
                      </span>
                    </React.Fragment>
                  ))}
                </div>
              </Card>

              {selectedBrand ? (
                /* ── brand drill-down ── */
                <Card
                  size="small"
                  className="cx-card"
                  title={
                    <Space>
                      <Button
                        size="small"
                        icon={<ArrowLeftOutlined />}
                        onClick={() => setSelectedBrand(null)}
                      >
                        Brands
                      </Button>
                      <Text strong style={{ fontSize: 15 }}>{selectedBrand}</Text>
                      <Text type="secondary" style={{ fontSize: 12.5, fontWeight: 400 }}>
                        {brandMentions.length} mentions{brandLinks.length > 0 && ` · ${brandLinks.length} linked`}
                      </Text>
                    </Space>
                  }
                >
                  {brandProductCounts.length > 0 && (
                    <div style={{ marginBottom: 12 }}>
                      <Text type="secondary" style={{ fontSize: 12 }}>Products: </Text>
                      <Space wrap size={[4, 4]}>
                        {brandProductCounts.map((p) => (
                          <Tag key={p.name}>{p.name} × {p.count}</Tag>
                        ))}
                      </Space>
                    </div>
                  )}
                  <Table<MentionRow>
                    rowKey={mentionKey}
                    size="small"
                    columns={brandMentionColumns}
                    dataSource={brandMentions}
                    pagination={{ pageSize: 25, size: "small" }}
                    scroll={{ x: 1000 }}
                  />
                </Card>
              ) : (
                /* ── overview / all mentions ── */
                <Card
                  size="small"
                  className="cx-card"
                  title={
                    <Segmented
                      value={view}
                      onChange={(v) => setView(v as "overview" | "all")}
                      options={[
                        { label: `Brands (${detail.brands?.length ?? 0})`, value: "overview" },
                        { label: `All mentions (${detail.mentions?.length ?? 0})`, value: "all" },
                      ]}
                    />
                  }
                >
                  {view === "overview" ? (
                    <Table<BrandAgg>
                      rowKey="brand_name"
                      size="small"
                      columns={brandColumns}
                      dataSource={detail.brands || []}
                      pagination={{ pageSize: 25, size: "small" }}
                      onRow={(r: BrandAgg) => ({
                        onClick: () => setSelectedBrand(r.brand_name),
                        style: { cursor: "pointer" },
                      })}
                    />
                  ) : (
                    <Table<MentionRow>
                      rowKey={mentionKey}
                      size="small"
                      columns={mentionColumns}
                      dataSource={detail.mentions || []}
                      pagination={{ pageSize: 50, size: "small", showSizeChanger: true }}
                      scroll={{ x: 1150 }}
                    />
                  )}
                </Card>
              )}
            </>
          )}
        </Col>
      </Row>
    </div>
    </ConfigProvider>
  );
}
