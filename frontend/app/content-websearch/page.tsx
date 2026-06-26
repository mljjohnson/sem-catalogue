"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useState } from "react";
import axios from "axios";
import {
  App, Alert, Button, Card, Descriptions, Empty, Input, Space, Spin,
  Table, Tag, Typography,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import { GlobalOutlined, ThunderboltOutlined, LinkOutlined } from "@ant-design/icons";

const { Title, Paragraph, Text, Link } = Typography;

const API_BASE =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const WBASE = `${API_BASE}/content-websearch-api`;

// ─── types (mirror routes_websearch.run_websearch_extraction output) ─────────

type WSItem = {
  product_name: string;
  brand: string;
  network: string;
  star_rating: string;
  superlative: string;
  price_or_detail: string;
  cta_text: string;
  cta_url: string;
  is_monetised: boolean;
  promotion: string;
  is_most_popular: boolean;
  notes: string;
};

type WSComponent = {
  index: number;
  widget_type: string;
  heading: string;
  items: WSItem[];
  notes: string;
};

type WebSearchResult = {
  url: string;
  components: WSComponent[];
  debug: {
    model?: string;
    component_count?: number;
    item_count?: number;
    component_counts?: Record<string, number>;
    web_search_calls?: number;
    took_s?: number;
    usage?: Record<string, number>;
    duration_ms?: number;
  };
};

const TYPE_COLOR: Record<string, string> = {
  fpo: "gold",
  product_card: "blue",
  table: "geekblue",
  carousel: "purple",
  cta: "cyan",
  sticky_header: "magenta",
  other: "default",
};

function typeTag(t?: string) {
  const v = t || "?";
  return <Tag color={TYPE_COLOR[v] || "default"}>{v}</Tag>;
}

export default function ContentWebSearchPage() {
  return (
    <App>
      <Inner />
    </App>
  );
}

function Inner() {
  const { message } = App.useApp();
  const [url, setUrl] = useState("");
  const [model, setModel] = useState("");
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<WebSearchResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  const run = async () => {
    const u = url.trim();
    if (!u) {
      message.warning("Enter a URL first");
      return;
    }
    setLoading(true);
    setError(null);
    setResult(null);
    try {
      const r = await axios.post<WebSearchResult>(`${WBASE}/extract`, {
        url: u,
        model: model.trim() || undefined,
      });
      setResult(r.data);
      message.success(`Done in ${((r.data.debug?.duration_ms ?? 0) / 1000).toFixed(1)}s`);
    } catch (e) {
      const detail =
        (axios.isAxiosError(e) && (e.response?.data?.detail || e.message)) ||
        String(e);
      setError(detail);
      message.error("Extraction failed");
    } finally {
      setLoading(false);
    }
  };

  const itemCols: ColumnsType<WSItem> = [
    { title: "Product", dataIndex: "product_name", key: "product_name",
      render: (v: string, r: WSItem) => (
        <Space size={6}>
          <span>{v || <Text type="secondary">—</Text>}</span>
          {r.is_most_popular && <Tag color="gold" style={{ fontSize: 11 }}>most popular</Tag>}
        </Space>
      ) },
    { title: "Brand", dataIndex: "brand", key: "brand", width: 120,
      render: (v: string) => v || <Text type="secondary">—</Text> },
    { title: "Network", dataIndex: "network", key: "network", width: 100,
      render: (v: string) => v ? <Tag color="volcano">{v}</Tag> : <Text type="secondary">—</Text> },
    { title: "Rating", dataIndex: "star_rating", key: "star_rating", width: 70,
      render: (v: string) => v || <Text type="secondary">—</Text> },
    { title: "Superlative", dataIndex: "superlative", key: "superlative", width: 150,
      render: (v: string) => v ? <Text style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
    { title: "Price / detail", dataIndex: "price_or_detail", key: "price_or_detail", width: 140,
      render: (v: string) => v ? <Text style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
    { title: "CTA", dataIndex: "cta_text", key: "cta_text", width: 150,
      render: (v: string, r: WSItem) => (
        <Space size={4}>
          <span>{v || <Text type="secondary">—</Text>}</span>
          {r.cta_url && (
            <Link href={r.cta_url} target="_blank" rel="noreferrer">
              <LinkOutlined />
            </Link>
          )}
        </Space>
      ) },
    { title: "Monetised", dataIndex: "is_monetised", key: "is_monetised", width: 90,
      render: (v: boolean) => v ? <Tag color="green">yes</Tag> : <Tag>no</Tag> },
    { title: "Promotion", dataIndex: "promotion", key: "promotion",
      render: (v: string) => v ? <Text type="warning" style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
  ];

  const d = result?.debug;

  return (
    <div style={{ maxWidth: 1320, margin: "0 auto", padding: "28px 24px 80px" }}>
      <Space align="center" size={10} style={{ marginBottom: 4 }}>
        <GlobalOutlined style={{ fontSize: 24, color: "#EA7F67" }} />
        <Title level={3} style={{ margin: 0 }}>Web-search extraction (experiment)</Title>
      </Space>
      <Paragraph type="secondary" style={{ maxWidth: 820 }}>
        No S3, no ScrapingBee, no HTML parsing. We hand the <b>URL</b> and a{" "}
        <b>target schema</b> straight to an OpenAI model with the built-in{" "}
        <b>web_search</b> tool — it browses the live page and returns the
        monetisable components structured the way we want them. Network /
        monetisation are best-effort inferences (no DOM access), so treat this as
        a sandbox for comparing against the DOM pipelines.
      </Paragraph>

      <Card size="small" style={{ marginBottom: 20 }}>
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <Input
            size="large"
            placeholder="https://www.forbes.com/advisor/..."
            value={url}
            onChange={(e) => setUrl(e.target.value)}
            onPressEnter={run}
            allowClear
            prefix={<GlobalOutlined style={{ color: "#bbb" }} />}
          />
          <Space wrap size={12}>
            <Input
              placeholder="model override (optional)"
              value={model}
              onChange={(e) => setModel(e.target.value)}
              style={{ width: 240 }}
              allowClear
            />
            <Button
              type="primary"
              icon={<ThunderboltOutlined />}
              onClick={run}
              loading={loading}
            >
              Run extraction
            </Button>
          </Space>
        </Space>
      </Card>

      {loading && (
        <Card style={{ textAlign: "center", padding: "40px 0" }}>
          <Spin size="large" />
          <Paragraph type="secondary" style={{ marginTop: 16 }}>
            Browsing the live page with web_search — this usually takes 20-60s.
          </Paragraph>
        </Card>
      )}

      {error && !loading && (
        <Alert type="error" showIcon message="Extraction failed" description={error} style={{ marginBottom: 20 }} />
      )}

      {result && !loading && (
        <Space direction="vertical" size={20} style={{ width: "100%" }}>
          <Card size="small" title="Run summary">
            <Descriptions size="small" column={{ xs: 1, sm: 2, md: 3 }} bordered>
              <Descriptions.Item label="Model">{d?.model || "—"}</Descriptions.Item>
              <Descriptions.Item label="Duration">{((d?.duration_ms ?? 0) / 1000).toFixed(1)}s</Descriptions.Item>
              <Descriptions.Item label="web_search calls">{d?.web_search_calls ?? 0}</Descriptions.Item>
              <Descriptions.Item label="Components">{d?.component_count ?? 0}</Descriptions.Item>
              <Descriptions.Item label="Items">{d?.item_count ?? 0}</Descriptions.Item>
              <Descriptions.Item label="Tokens">
                {d?.usage?.total_tokens ?? "—"}
              </Descriptions.Item>
            </Descriptions>

            {d?.component_counts && Object.keys(d.component_counts).length > 0 && (
              <div style={{ marginTop: 16 }}>
                <Text strong style={{ fontSize: 12 }}>Items by widget type</Text>
                <div style={{ marginTop: 8, display: "flex", flexWrap: "wrap", gap: 8 }}>
                  {Object.entries(d.component_counts).map(([k, v]) => (
                    <Tag key={k} color={TYPE_COLOR[k] || "default"}>{k}: {v}</Tag>
                  ))}
                </div>
              </div>
            )}
          </Card>

          <Card size="small" title={<Space><GlobalOutlined /> Catalogued components ({result.components.length})</Space>}>
            {result.components.length === 0 ? (
              <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No components returned" />
            ) : (
              <Space direction="vertical" size={16} style={{ width: "100%" }}>
                {result.components.map((comp) => (
                  <div key={comp.index}>
                    <Space size={8} wrap style={{ marginBottom: 6 }}>
                      <Text strong>#{comp.index}</Text>
                      {typeTag(comp.widget_type)}
                      {comp.heading && <Text type="secondary">“{comp.heading}”</Text>}
                    </Space>
                    {comp.notes && (
                      <Paragraph type="secondary" style={{ fontSize: 12, margin: "0 0 6px" }}>
                        {comp.notes}
                      </Paragraph>
                    )}
                    <Table
                      dataSource={(comp.items || []).map((it, i) => ({ ...it, _k: i }))}
                      rowKey="_k"
                      columns={itemCols}
                      size="small"
                      pagination={false}
                      scroll={{ x: "max-content" }}
                      locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No items" /> }}
                    />
                  </div>
                ))}
              </Space>
            )}
          </Card>
        </Space>
      )}
    </div>
  );
}
