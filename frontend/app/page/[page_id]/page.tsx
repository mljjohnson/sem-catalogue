"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { useParams, useSearchParams } from "next/navigation";
import axios from "axios";
import { Card, Typography, Tag, Table, Skeleton, Space, Select } from "antd";

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type HistoryItem = { extract_id: number; created_at: string; url: string };

export default function PageDetail() {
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

  // Load the history list once on mount
  React.useEffect(() => {
    async function loadHistory() {
      try {
        const res = await axios.get<{ items: HistoryItem[] }>(
          `${API_BASE}/ai/extracts/${pageId}/history`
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
            ? `${API_BASE}/ai/extracts/${pageId}?extract_id=${selectedExtractId}`
            : `${API_BASE}/ai/extracts/${pageId}`;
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

  const formatExtractDate = (created_at: string) => {
    // created_at is a string from the DB; try to parse it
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
  const otherPromos = ((data?.data?.other_promotions as any[]) || []).map((promo, idx) => ({
    ...promo,
    _uniqueKey: `promo-${idx}-${promo.description || ''}-${promo.code || ''}`,
  }));

  return (
    <div style={{ padding: "40px 24px 24px", maxWidth: 1200, margin: "0 auto" }}>
      <div style={{ marginBottom: 24 }}>
        <Typography.Title level={2} style={{ margin: 0 }}>
          Page Details — {data?.url ? (
            <Typography.Text type="secondary" style={{ fontWeight: 400, fontSize: 18 }}>
              <a href={data.url} target="_blank" rel="noreferrer">{data.url}</a>
            </Typography.Text>
          ) : null}
        </Typography.Title>
        <Space direction="vertical" size={4} style={{ marginTop: 8 }}>
          {data?.last_seen && (
            <Typography.Text type="secondary" style={{ fontSize: 14 }}>
              Last seen: {new Date(data.last_seen).toLocaleDateString()}
            </Typography.Text>
          )}
          {history.length > 0 && (
            <Space size={8} align="center" wrap>
              <Typography.Text type="secondary" style={{ fontSize: 13 }}>
                Extract:
              </Typography.Text>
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
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  {history.length} snapshots
                </Typography.Text>
              )}
            </Space>
          )}
        </Space>
        <div className="title-accent" />
      </div>

      {loading ? (
        <Card className="elevate fade-in" style={{ marginBottom: 16 }}>
          <Skeleton active paragraph={{ rows: 6 }} />
        </Card>
      ) : error ? (
        <Card className="elevate fade-in" style={{ marginBottom: 16 }}>
          <div style={{ padding: "24px", textAlign: "center" }}>
            <Typography.Title level={4} type="warning">⚠️ {error}</Typography.Title>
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
      ) : !error && (
        <>
          {listings.length > 0 && (
            <Card className="elevate fade-in" title={`Listings (${listings.length})`} style={{ marginBottom: 16 }}>
              <Table
                rowKey={(r: any) => r._uniqueKey}
                dataSource={listings}
                pagination={false}
                size="small"
                tableLayout="fixed"
                scroll={{ x: true }}
                columns={[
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
                  { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                  { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
                  { title: "Position", dataIndex: "position", key: "position", width: 90, align: "center" },
                  { title: "Has promo", dataIndex: "has_promotion", key: "has_promotion", width: 110, align: "center", render: (v: boolean) => (v ? <Tag style={{ borderColor: "#22c55e", color: "#22c55e", background: "transparent" }}>Yes</Tag> : <Tag style={{ borderColor: "#9ca3af", color: "#6b7280", background: "transparent" }}>No</Tag>) },
                ]}
              />
            </Card>
          )}

          <Card className="elevate fade-in" title={`Other promotions (${otherPromos.length})`} style={{ marginBottom: 16 }}>
            <Table
              rowKey={(r: any) => r._uniqueKey}
              dataSource={otherPromos}
              pagination={false}
              size="small"
              tableLayout="fixed"
              scroll={{ x: true }}
              columns={[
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
                { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
              ]}
            />
          </Card>
        </>
      )}
    </div>
  );
}


