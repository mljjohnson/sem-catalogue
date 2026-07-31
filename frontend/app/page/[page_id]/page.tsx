"use client";

// SEM per-page report — cx design system, ember (orange) theme.
//
// Shows the latest AI extract for a page (listings + other promotions) plus,
// when available, the editorial brand/product mentions from the mentions
// pipeline (GET /mentions-api/by-url). Historical extracts selectable via
// the snapshots dropdown.

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { useParams, useSearchParams } from "next/navigation";
import axios from "axios";
import {
  Card, Typography, Tag, Table, Skeleton, Space, Select, ConfigProvider, Tooltip, Button,
} from "antd";
import { ExportOutlined } from "@ant-design/icons";
import { getApiBase } from "@/src/lib/api";


type HistoryItem = { extract_id: number; created_at: string; url: string };

type MentionRow = {
  id?: number;
  kind: string;
  brand_name: string | null;
  product_name: string | null;
  surface_text: string;
  seg_idx: number;
  char_start: number;
  snippet: string | null;
  block_type: string | null;
  container_type: string | null;
  heading_context: string | null;
  link_url: string | null;
  link_type: string | null;
  match_method: string;
  confidence: string;
};

type BrandAgg = {
  brand_name: string;
  mentions: number;
  products: string[];
  methods: string[];
  linked: number;
};

type MentionData = {
  id: number;
  created_at: string | null;
  mention_count: number;
  mentions: MentionRow[];
  brands: BrandAgg[];
};

const METHOD_COLOR: Record<string, string> = { lexicon: "green", link: "blue", llm: "purple" };

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    const host = u.hostname.replace(/^www\./, "");
    if (host === "forbes.com") {
      const rest = u.pathname.replace(/^\/[^/]+/, "");
      return rest || host;
    }
    return host + u.pathname;
  } catch {
    return url;
  }
}

export default function PageDetail() {
  return (
    <React.Suspense fallback={null}>
      <PageDetailInner />
    </React.Suspense>
  );
}

function PageDetailInner() {
  const params = useParams<{ page_id: string }>();
  const pageId = params?.page_id as string;
  const searchParams = useSearchParams();
  const [data, setData] = React.useState<any>(null);
  const [loading, setLoading] = React.useState<boolean>(true);
  const [error, setError] = React.useState<string | null>(null);
  // Historical extracts dropdown — seed from ?extract_id= if present in URL.
  const [history, setHistory] = React.useState<HistoryItem[]>([]);
  const [selectedExtractId, setSelectedExtractId] = React.useState<number | undefined>(
    searchParams.get("extract_id") ? Number(searchParams.get("extract_id")) : undefined
  );
  // Editorial mentions (latest completed run for this URL, if any)
  const [mentionData, setMentionData] = React.useState<MentionData | null>(null);
  const [mentionsChecked, setMentionsChecked] = React.useState(false);

  // Load the history list once on mount
  React.useEffect(() => {
    async function loadHistory() {
      try {
        const res = await axios.get<{ items: HistoryItem[] }>(
          `${getApiBase()}/ai/extracts/${pageId}/history`
        );
        setHistory(res.data.items || []);
      } catch (err) {
        // Non-fatal — dropdown just stays empty
        console.warn("Failed to load extract history:", err);
      }
    }
    if (pageId) loadHistory();
  }, [pageId]);

  // (Re)load the extract whenever the page or the selected extract changes
  React.useEffect(() => {
    async function load() {
      setLoading(true);
      setError(null);
      try {
        const url =
          selectedExtractId !== undefined
            ? `${getApiBase()}/ai/extracts/${pageId}?extract_id=${selectedExtractId}`
            : `${getApiBase()}/ai/extracts/${pageId}`;
        const res = await axios.get(url);
        if (res.data.error) {
          setError(res.data.message || res.data.error);
          setData(res.data);
        } else {
          setData(res.data);
        }
      } catch (err: any) {
        setError(err.response?.data?.message || err.message || "Failed to load page data");
      } finally {
        setLoading(false);
      }
    }
    if (pageId) load();
  }, [pageId, selectedExtractId]);

  // Once we know the page URL, look for the latest editorial-mentions run.
  React.useEffect(() => {
    const url = data?.url as string | undefined;
    if (!url) return;
    let cancelled = false;
    (async () => {
      try {
        const res = await axios.get<MentionData>(`${getApiBase()}/mentions-api/by-url`, { params: { url } });
        if (!cancelled) setMentionData(res.data);
      } catch {
        // 404 = no run yet; anything else — degrade silently, section shows CTA
        if (!cancelled) setMentionData(null);
      } finally {
        if (!cancelled) setMentionsChecked(true);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [data?.url]);

  const formatExtractDate = (created_at: string) => {
    const d = new Date(created_at);
    if (isNaN(d.getTime())) return created_at;
    return d.toLocaleString(undefined, {
      year: "numeric",
      month: "short",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
    });
  };

  const listings = ((data?.data?.listings as any[]) || []).map((listing, idx) => ({
    ...listing,
    _uniqueKey: `listing-${idx}-${listing.brand_name || ''}-${listing.product_name || ''}`,
  }));
  const activeListings = listings.filter((l: any) => !l.hidden);
  const nonActiveListings = listings.filter((l: any) => !!l.hidden);
  const otherPromos = ((data?.data?.other_promotions as any[]) || []).map((promo, idx) => ({
    ...promo,
    _uniqueKey: `promo-${idx}-${promo.description || ''}-${promo.code || ''}`,
  }));
  const activeOtherPromos = otherPromos.filter((p: any) => !p.hidden);
  const nonActiveOtherPromos = otherPromos.filter((p: any) => !!p.hidden);

  const tableTheme = {
    components: {
      Table: {
        headerBg: "#ea580c",
        headerColor: "#ffffff",
        headerSortActiveBg: "#c2410c",
        headerSortHoverBg: "#f97316",
        headerSplitColor: "rgba(255,255,255,0.22)",
        borderColor: "#e6ebf2",
      },
    },
  };

  const listingColumns = [
    { title: "Brand", dataIndex: "brand_name", key: "brand_name", width: 140 },
    { title: "Product", dataIndex: "product_name", key: "product_name", width: 180, render: (v: string, r: any) => v || r.product_offer_name || "—" },
    {
      title: "Product ID",
      dataIndex: "item_id",
      key: "item_id",
      width: 130,
      render: (v: string) =>
        v ? (
          <Typography.Text copyable style={{ fontSize: 12, fontFamily: "monospace" }}>{v}</Typography.Text>
        ) : (
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>—</Typography.Text>
        ),
    },
    { title: "Description", dataIndex: "description", key: "description" },
    { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="orange">{v}</Tag> : <span />) },
    { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
    { title: "Position", dataIndex: "position", key: "position", width: 90, align: "center" as const },
    { title: "Has promo", dataIndex: "has_promotion", key: "has_promotion", width: 110, align: "center" as const, render: (v: boolean) => (v ? <Tag style={{ borderColor: "#22c55e", color: "#22c55e", background: "transparent" }}>Yes</Tag> : <Tag style={{ borderColor: "#9ca3af", color: "#6b7280", background: "transparent" }}>No</Tag>) },
  ];

  const otherPromoColumns = [
    { title: "Description", dataIndex: "description", key: "description", render: (v: string) => (v ? <span>{v}</span> : <Typography.Text type="secondary">—</Typography.Text>) },
    {
      title: "Product ID",
      dataIndex: "item_id",
      key: "item_id",
      width: 130,
      render: (v: string) =>
        v ? (
          <Typography.Text copyable style={{ fontSize: 12, fontFamily: "monospace" }}>{v}</Typography.Text>
        ) : (
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>—</Typography.Text>
        ),
    },
    { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="orange">{v}</Tag> : <span />) },
    { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
  ];

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
      <div className="cx-scope cx-ember cx-row-zebra" style={{ maxWidth: 1400, margin: "0 auto", padding: "28px 24px 48px" }}>
        {/* ── Hero ── */}
        <div className="cx-hero" style={{ padding: "22px 24px", marginBottom: 18 }}>
          <span className="cx-eyebrow">Page report</span>
          <div style={{ display: "flex", justifyContent: "space-between", gap: 16, flexWrap: "wrap", alignItems: "flex-start", marginTop: 12 }}>
            <Typography.Title level={3} style={{ margin: 0, fontWeight: 800, letterSpacing: "-0.01em", wordBreak: "break-word" }}>
              {data?.url ? urlLabel(data.url) : `Page ${pageId}`}
            </Typography.Title>
            {data?.url && (
              <a href={data.url} target="_blank" rel="noreferrer">
                <Button className="cx-btn-gradient" size="small" icon={<ExportOutlined />}>Open page</Button>
              </a>
            )}
          </div>
          <div style={{ marginTop: 10 }}>
            <Space size={8} align="center" wrap>
              {data?.last_seen && (
                <Tag>Last seen {new Date(data.last_seen).toLocaleDateString()}</Tag>
              )}
              {history.length > 0 && (
                <Space size={6} align="center">
                  <Typography.Text style={{ fontSize: 12, color: "#64748b" }}>Snapshot:</Typography.Text>
                  <Select
                    size="small"
                    style={{ minWidth: 240 }}
                    value={selectedExtractId ?? (data?.extract_id as number | undefined)}
                    onChange={(v) => setSelectedExtractId(v)}
                    options={history.map((h, idx) => ({
                      value: h.extract_id,
                      label: `${formatExtractDate(h.created_at)}${idx === 0 ? " (latest)" : ""}`,
                    }))}
                  />
                  {history.length > 1 && (
                    <Typography.Text style={{ fontSize: 12, color: "#94a3b8" }}>
                      {history.length} snapshots
                    </Typography.Text>
                  )}
                </Space>
              )}
            </Space>
          </div>
          {!loading && !error && (
            <div style={{ display: "flex", gap: 10, marginTop: 16, flexWrap: "wrap" }}>
              <div className="cx-stat">
                <span className="cx-stat__value">{activeListings.length}</span>
                <span className="cx-stat__label">Active listings</span>
              </div>
              <div className="cx-stat">
                <span className="cx-stat__value">{nonActiveListings.length}</span>
                <span className="cx-stat__label">Non-active</span>
              </div>
              <div className="cx-stat">
                <span className="cx-stat__value">{activeListings.filter((l: any) => l.has_promotion).length}</span>
                <span className="cx-stat__label">With promo</span>
              </div>
              <div className="cx-stat">
                <span className="cx-stat__value">{activeOtherPromos.length}</span>
                <span className="cx-stat__label">Other promos</span>
              </div>
              {mentionData && (
                <>
                  <div className="cx-stat">
                    <span className="cx-stat__value">{mentionData.brands.length}</span>
                    <span className="cx-stat__label">Brands mentioned</span>
                  </div>
                  <div className="cx-stat">
                    <span className="cx-stat__value">{mentionData.mention_count}</span>
                    <span className="cx-stat__label">Editorial mentions</span>
                  </div>
                </>
              )}
            </div>
          )}
        </div>

        {loading ? (
          <Card className="cx-card" style={{ marginBottom: 16 }}>
            <Skeleton active paragraph={{ rows: 6 }} />
          </Card>
        ) : error ? (
          <Card className="cx-card" style={{ marginBottom: 16 }}>
            <div style={{ padding: "24px", textAlign: "center" }}>
              <Typography.Title level={4} type="warning">{error}</Typography.Title>
              {data?.url && (
                <Typography.Paragraph type="secondary">
                  URL: <a href={data.url} target="_blank" rel="noreferrer">{data.url}</a>
                </Typography.Paragraph>
              )}
              {data?.catalogued !== undefined && (
                <Typography.Paragraph type="secondary">
                  Catalogued: {data.catalogued === 1 ? "Yes" : "No"} | Page Status: {data.page_status || "Unknown"}
                </Typography.Paragraph>
              )}
              <Typography.Paragraph>
                This page needs to be processed through the cataloguer to view its details.
              </Typography.Paragraph>
            </div>
          </Card>
        ) : (
          <>
            {activeListings.length > 0 && (
              <Card className="cx-card" title={`Active listings (${activeListings.length})`} style={{ marginBottom: 16 }}>
                <ConfigProvider theme={tableTheme}>
                  <Table
                    rowKey={(r: any) => r._uniqueKey}
                    dataSource={activeListings}
                    pagination={false}
                    size="small"
                    tableLayout="fixed"
                    scroll={{ x: true }}
                    columns={listingColumns}
                  />
                </ConfigProvider>
              </Card>
            )}

            <Card
              className="cx-card"
              title={
                <Space size={8} wrap>
                  <span>{`Non-active listings (${nonActiveListings.length})`}</span>
                  <Tag>hideProduct</Tag>
                  <Typography.Text type="secondary" style={{ fontSize: 12, fontWeight: 400 }}>
                    Configured on the page but not shown live
                  </Typography.Text>
                </Space>
              }
              style={{ marginBottom: 16 }}
            >
              {nonActiveListings.length > 0 ? (
                <ConfigProvider theme={tableTheme}>
                  <Table
                    rowKey={(r: any) => r._uniqueKey}
                    dataSource={nonActiveListings}
                    pagination={false}
                    size="small"
                    tableLayout="fixed"
                    scroll={{ x: true }}
                    columns={listingColumns}
                  />
                </ConfigProvider>
              ) : (
                <Typography.Text type="secondary">
                  No non-active listings in this extract
                  {listings.length > 0 && listings.every((l: any) => l.hidden === undefined)
                    ? " (this snapshot predates the hidden flag — re-catalogue to refresh)."
                    : "."}
                </Typography.Text>
              )}
            </Card>

            <Card className="cx-card" title={`Other promotions (${activeOtherPromos.length})`} style={{ marginBottom: 16 }}>
              <ConfigProvider theme={tableTheme}>
                <Table
                  rowKey={(r: any) => r._uniqueKey}
                  dataSource={activeOtherPromos}
                  pagination={false}
                  size="small"
                  tableLayout="fixed"
                  scroll={{ x: true }}
                  columns={otherPromoColumns}
                />
              </ConfigProvider>
            </Card>

            {nonActiveOtherPromos.length > 0 && (
              <Card
                className="cx-card"
                title={`Non-active other promotions (${nonActiveOtherPromos.length})`}
                style={{ marginBottom: 16 }}
              >
                <ConfigProvider theme={tableTheme}>
                  <Table
                    rowKey={(r: any) => r._uniqueKey}
                    dataSource={nonActiveOtherPromos}
                    pagination={false}
                    size="small"
                    tableLayout="fixed"
                    scroll={{ x: true }}
                    columns={otherPromoColumns}
                  />
                </ConfigProvider>
              </Card>
            )}

            {/* ── Editorial mentions (mentions pipeline) ──
                Internal-only feature for now: the card renders ONLY when a
                mentions run already exists for this URL, and never links to
                the /mentions workbench (kept un-navigable until it ships). */}
            {mentionsChecked && mentionData && (
            <Card
              className="cx-card"
              title={`Editorial mentions (${mentionData.mention_count})`}
              extra={
                mentionData.created_at && (
                  <Typography.Text style={{ fontSize: 12, color: "#94a3b8" }}>
                    Run #{mentionData.id} · {new Date(mentionData.created_at).toLocaleString()}
                  </Typography.Text>
                )
              }
              style={{ marginBottom: 16 }}
            >
              <ConfigProvider theme={tableTheme}>
                  <Table
                    rowKey={(r: BrandAgg) => r.brand_name}
                    dataSource={mentionData.brands}
                    pagination={mentionData.brands.length > 15 ? { pageSize: 15, size: "small" } : false}
                    size="small"
                    columns={[
                      {
                        title: "Brand",
                        dataIndex: "brand_name",
                        key: "brand_name",
                        width: 220,
                        render: (v: string) => <span style={{ fontWeight: 600 }}>{v}</span>,
                      },
                      { title: "Mentions", dataIndex: "mentions", key: "mentions", width: 90, align: "center" },
                      {
                        title: "Products mentioned",
                        dataIndex: "products",
                        key: "products",
                        render: (products: string[]) =>
                          products.length ? (
                            <Space size={4} wrap>
                              {products.map((p) => (
                                <Tag key={p} style={{ marginInlineEnd: 0 }}>{p}</Tag>
                              ))}
                            </Space>
                          ) : (
                            <Typography.Text type="secondary" style={{ fontSize: 12 }}>—</Typography.Text>
                          ),
                      },
                      {
                        title: "Linked",
                        dataIndex: "linked",
                        key: "linked",
                        width: 80,
                        align: "center",
                        render: (v: number, r: BrandAgg) => (
                          <Tooltip title="Mentions overlapping an anchor">
                            <span>{v}/{r.mentions}</span>
                          </Tooltip>
                        ),
                      },
                      {
                        title: "Found via",
                        dataIndex: "methods",
                        key: "methods",
                        width: 160,
                        render: (methods: string[]) => (
                          <Space size={4} wrap>
                            {methods.map((m) => (
                              <Tag key={m} color={METHOD_COLOR[m] || "default"} style={{ marginInlineEnd: 0 }}>{m}</Tag>
                            ))}
                          </Space>
                        ),
                      },
                    ]}
                  />
                </ConfigProvider>
            </Card>
            )}
          </>
        )}
      </div>
    </ConfigProvider>
  );
}
