"use client";

// Editorial mentions summary card, shared across report pages.
//
// Fetches the latest completed mentions run for a URL (GET
// /mentions-api/by-url) and renders the brand rollup. When no run exists it
// offers a "Run mentions extraction" CTA (POST /mentions-api/extract — the
// endpoint is synchronous and typically takes 1-3 minutes; the button shows a
// spinner for the duration). Every run links through to the highlight view.
//
// Used by the content report (/content/pages/[page_id]); the older SEM report
// (/page/[page_id]) still carries its own inline copy of this card and can be
// migrated here later.

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import Link from "next/link";
import axios from "axios";
import { Button, Card, Empty, Skeleton, Space, Table, Tag, Tooltip, Typography } from "antd";
import { HighlightOutlined, PlayCircleOutlined } from "@ant-design/icons";
import { getApiBase } from "@/src/lib/api";

type BrandAgg = {
  brand_name: string;
  mentions: number;
  products: string[];
  methods: string[];
  linked: number;
};

type MentionData = {
  id: number;
  status?: string;
  created_at: string | null;
  mention_count: number;
  brands: BrandAgg[];
  error?: string | null;
};

const METHOD_COLOR: Record<string, string> = { lexicon: "green", link: "blue", llm: "purple" };

export default function EditorialMentionsCard({ url }: { url: string }) {
  const [data, setData] = React.useState<MentionData | null>(null);
  const [checked, setChecked] = React.useState(false);
  const [running, setRunning] = React.useState(false);
  const [runError, setRunError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!url) return;
    let cancelled = false;
    (async () => {
      try {
        const res = await axios.get<MentionData>(`${getApiBase()}/mentions-api/by-url`, {
          params: { url },
        });
        if (!cancelled) setData(res.data);
      } catch {
        // 404 = no run yet; anything else degrades to the CTA state too.
        if (!cancelled) setData(null);
      } finally {
        if (!cancelled) setChecked(true);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [url]);

  const runExtraction = React.useCallback(async () => {
    setRunning(true);
    setRunError(null);
    try {
      // Synchronous endpoint — the response is the completed run summary.
      const res = await axios.post<MentionData>(
        `${getApiBase()}/mentions-api/extract`,
        { url },
        { timeout: 10 * 60 * 1000 },
      );
      if (res.data.status === "failed") {
        setRunError(res.data.error || "Extraction failed");
      } else {
        setData(res.data);
      }
    } catch (err) {
      const detail = axios.isAxiosError(err)
        ? (err.response?.data as { detail?: string } | undefined)?.detail || err.message
        : "Extraction failed";
      setRunError(detail);
    } finally {
      setRunning(false);
    }
  }, [url]);

  if (!checked) {
    return (
      <Card size="small" className="cx-card" title="Editorial mentions" style={{ marginTop: 16 }}>
        <Skeleton active paragraph={{ rows: 2 }} />
      </Card>
    );
  }

  if (!data) {
    return (
      <Card size="small" className="cx-card" title="Editorial mentions" style={{ marginTop: 16 }}>
        <Empty
          image={Empty.PRESENTED_IMAGE_SIMPLE}
          description="No mentions run for this page yet."
        >
          <Space direction="vertical" size={8}>
            <Button
              type="primary"
              icon={<PlayCircleOutlined />}
              loading={running}
              onClick={runExtraction}
            >
              {running ? "Extracting (takes a couple of minutes)…" : "Run mentions extraction"}
            </Button>
            {runError && (
              <Typography.Text type="danger" style={{ fontSize: 12 }}>
                {runError}
              </Typography.Text>
            )}
          </Space>
        </Empty>
      </Card>
    );
  }

  return (
    <Card
      size="small"
      className="cx-card"
      title={`Editorial mentions (${data.mention_count})`}
      style={{ marginTop: 16 }}
      extra={
        <Space size={12}>
          {data.created_at && (
            <Typography.Text style={{ fontSize: 12, color: "#94a3b8" }}>
              Run #{data.id} · {new Date(data.created_at).toLocaleString()}
            </Typography.Text>
          )}
          <Link href={`/content/mentions/highlight/${data.id}`}>
            <Button size="small" icon={<HighlightOutlined />}>
              Highlight view
            </Button>
          </Link>
        </Space>
      }
    >
      <Table
        rowKey={(r: BrandAgg) => r.brand_name}
        dataSource={data.brands}
        pagination={data.brands.length > 15 ? { pageSize: 15, size: "small" } : false}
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
                    <Tag key={p} style={{ marginInlineEnd: 0 }}>
                      {p}
                    </Tag>
                  ))}
                </Space>
              ) : (
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  —
                </Typography.Text>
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
                <span>
                  {v}/{r.mentions}
                </span>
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
                  <Tag key={m} color={METHOD_COLOR[m] || "default"} style={{ marginInlineEnd: 0 }}>
                    {m}
                  </Tag>
                ))}
              </Space>
            ),
          },
        ]}
      />
    </Card>
  );
}
