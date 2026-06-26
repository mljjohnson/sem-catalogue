"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useState } from "react";
import axios from "axios";
import {
  App, Alert, Button, Card, Checkbox, Descriptions, Empty, Input, Space, Spin,
  Table, Tag, Tooltip, Typography,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import { ExperimentOutlined, ThunderboltOutlined, EyeOutlined } from "@ant-design/icons";
import { GroupedCards, type Card_ } from "../content/cardsTable";

const { Title, Paragraph, Text } = Typography;

const API_BASE =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const VBASE = `${API_BASE}/content-vision-api`;

// ─── types (mirror routes_vision.run_vision_extraction output) ───────────────

type SpecItem = {
  product_name: string;
  brand: string;
  star_rating: string;
  superlative: string;
  price_or_detail: string;
  cta_text: string;
  promotion: string;
  is_most_popular: boolean;
  notes: string;
};

type SpecComponent = {
  index: number;
  widget_type: string;
  heading: string;
  approx_position: string;
  items: SpecItem[];
  notes: string;
};

// Pass 2 cards are the EXACT beta card shape, so we render them with the shared
// GroupedCards component — same columns / link breakdown as the live tool.
type VisionResult = {
  url: string;
  inventory: SpecComponent[];
  cards: Card_[];
  debug: {
    model?: string;
    screenshot_bytes?: number;
    contexts?: number;
    raw_contexts?: number;
    cards_returned?: number;
    inventory_counts?: Record<string, number>;
    card_counts?: Record<string, number>;
    pass1?: { model?: string; took_s?: number; usage?: Record<string, number> };
    pass2?: { model?: string; took_s?: number; usage?: Record<string, number> };
    duration_ms?: number;
    note?: string;
  };
};

// ─── widget-type colour map (Pass 1 spec tags) ───────────────────────────────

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

export default function ContentVisionPage() {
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
  const [forceLive, setForceLive] = useState(false);
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<VisionResult | null>(null);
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
      const r = await axios.post<VisionResult>(`${VBASE}/extract`, {
        url: u,
        model: model.trim() || undefined,
        force_live: forceLive,
      });
      setResult(r.data);
      message.success(`Done in ${(r.data.debug?.duration_ms ?? 0) / 1000}s`);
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

  const specItemCols: ColumnsType<SpecItem> = [
    { title: "Product", dataIndex: "product_name", key: "product_name",
      render: (v: string, r: SpecItem) => (
        <Space size={6}>
          <span>{v || <Text type="secondary">—</Text>}</span>
          {r.is_most_popular && <Tag color="gold" style={{ fontSize: 11 }}>most popular</Tag>}
        </Space>
      ) },
    { title: "Brand", dataIndex: "brand", key: "brand", width: 130,
      render: (v: string) => v || <Text type="secondary">—</Text> },
    { title: "Rating", dataIndex: "star_rating", key: "star_rating", width: 70,
      render: (v: string) => v || <Text type="secondary">—</Text> },
    { title: "Superlative", dataIndex: "superlative", key: "superlative", width: 160,
      render: (v: string) => v ? <Text style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
    { title: "Price / detail", dataIndex: "price_or_detail", key: "price_or_detail", width: 150,
      render: (v: string) => v ? <Text style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
    { title: "CTA", dataIndex: "cta_text", key: "cta_text", width: 130,
      render: (v: string) => v || <Text type="secondary">—</Text> },
    { title: "Promotion", dataIndex: "promotion", key: "promotion",
      render: (v: string) => v ? <Text type="warning" style={{ fontSize: 12 }}>{v}</Text> : <Text type="secondary">—</Text> },
  ];

  const d = result?.debug;
  const invCounts = d?.inventory_counts || {};
  const cardCounts = d?.card_counts || {};

  return (
    <div style={{ maxWidth: 1320, margin: "0 auto", padding: "28px 24px 80px" }}>
      <Space align="center" size={10} style={{ marginBottom: 4 }}>
        <ExperimentOutlined style={{ fontSize: 24, color: "#EA7F67" }} />
        <Title level={3} style={{ margin: 0 }}>Vision-first extraction (experiment)</Title>
      </Space>
      <Paragraph type="secondary" style={{ maxWidth: 820 }}>
        Screenshot-first, two-pass cataloguing. <b>Pass 1</b> shows the rendered
        page to a vision model, which reads off a <b>detailed spec</b> of every
        component and product (names, brands, ratings, CTAs, badges). <b>Pass 2</b>{" "}
        runs the <b>same beta extraction</b> over the page HTML — identical output
        (links, network, monetisation) — but with the Pass 1 spec injected as the
        authoritative guide for classification, so an FPO is caught from its
        visible banner. Nothing is stored; this is a sandbox.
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
            prefix={<EyeOutlined style={{ color: "#bbb" }} />}
          />
          <Space wrap size={12}>
            <Input
              placeholder="model override (optional)"
              value={model}
              onChange={(e) => setModel(e.target.value)}
              style={{ width: 240 }}
              allowClear
            />
            <Tooltip title="Skip the S3 archive and fetch a fresh screenshot + HTML live via ScrapingBee. Use if the archived copy is stale.">
              <Checkbox checked={forceLive} onChange={(e) => setForceLive(e.target.checked)}>
                Force live fetch
              </Checkbox>
            </Tooltip>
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
            Screenshotting, then two LLM passes — this usually takes 30-60s.
          </Paragraph>
        </Card>
      )}

      {error && !loading && (
        <Alert type="error" showIcon message="Extraction failed" description={error} style={{ marginBottom: 20 }} />
      )}

      {result && !loading && (
        <Space direction="vertical" size={20} style={{ width: "100%" }}>
          {d?.note && <Alert type="warning" showIcon message={d.note} />}

          <Card size="small" title="Run summary">
            <Descriptions size="small" column={{ xs: 1, sm: 2, md: 3 }} bordered>
              <Descriptions.Item label="Model">{d?.model || "—"}</Descriptions.Item>
              <Descriptions.Item label="Duration">{((d?.duration_ms ?? 0) / 1000).toFixed(1)}s</Descriptions.Item>
              <Descriptions.Item label="Screenshot">{Math.round((d?.screenshot_bytes ?? 0) / 1024)} KB</Descriptions.Item>
              <Descriptions.Item label="DOM contexts">{d?.contexts ?? 0}</Descriptions.Item>
              <Descriptions.Item label="Cards returned">{d?.cards_returned ?? 0}</Descriptions.Item>
              <Descriptions.Item label="Pass 1 / Pass 2">
                {(d?.pass1?.took_s ?? "?")}s / {(d?.pass2?.took_s ?? "?")}s
              </Descriptions.Item>
            </Descriptions>

            <div style={{ marginTop: 16 }}>
              <Text strong style={{ fontSize: 12 }}>Cross-check — vision inventory vs catalogued cards</Text>
              <div style={{ marginTop: 8, display: "flex", flexWrap: "wrap", gap: 8 }}>
                <CountCompare invCounts={invCounts} cardCounts={cardCounts} />
              </div>
            </div>
          </Card>

          <Card
            size="small"
            title={
              <Space>
                <EyeOutlined /> Pass 1 — vision spec ({result.inventory.length} components,{" "}
                {result.inventory.reduce((n, c) => n + (c.items?.length || 0), 0)} items)
              </Space>
            }
          >
            {result.inventory.length === 0 ? (
              <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="Vision saw no components" />
            ) : (
              <Space direction="vertical" size={16} style={{ width: "100%" }}>
                {result.inventory.map((comp) => (
                  <div key={comp.index}>
                    <Space size={8} wrap style={{ marginBottom: 6 }}>
                      <Text strong>#{comp.index}</Text>
                      {typeTag(comp.widget_type)}
                      <Tag>{comp.approx_position}</Tag>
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
                      columns={specItemCols}
                      size="small"
                      pagination={false}
                      locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No items read" /> }}
                    />
                  </div>
                ))}
              </Space>
            )}
          </Card>

          <Card size="small" title={<Space><ThunderboltOutlined /> Pass 2 — catalogued cards ({result.cards.length})</Space>}>
            {result.cards.length === 0 ? (
              <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No cards extracted" />
            ) : (
              <GroupedCards cards={result.cards} />
            )}
          </Card>
        </Space>
      )}
    </div>
  );
}

// Side-by-side count comparison. Maps inventory types to card_type families so
// "table" lines up with table_widget*, "cta" with cta_builder, etc. Mismatches
// are highlighted — that gap is the signal the experiment is meant to surface.
function CountCompare({
  invCounts,
  cardCounts,
}: {
  invCounts: Record<string, number>;
  cardCounts: Record<string, number>;
}) {
  const fold = (counts: Record<string, number>): Record<string, number> => {
    const out: Record<string, number> = {};
    for (const [k, v] of Object.entries(counts)) {
      let fam = k;
      if (k.startsWith("table")) fam = "table";
      else if (k.startsWith("carousel")) fam = "carousel";
      else if (k === "cta_builder" || k === "header_cta" || k === "cta") fam = "cta";
      else if (k === "credit_card_fpo" || k === "fpo") fam = "fpo";
      out[fam] = (out[fam] || 0) + v;
    }
    return out;
  };
  const inv = fold(invCounts);
  const card = fold(cardCounts);
  const families = Array.from(new Set([...Object.keys(inv), ...Object.keys(card)])).sort();
  if (!families.length) return <Text type="secondary">No widgets.</Text>;
  return (
    <>
      {families.map((f) => {
        const a = inv[f] || 0;
        const b = card[f] || 0;
        const match = a === b;
        return (
          <Tooltip key={f} title={match ? "Vision and cards agree" : "Mismatch — vision and catalogued counts differ"}>
            <Tag color={match ? "green" : "red"} style={{ fontSize: 12 }}>
              {f}: {a} → {b}
            </Tag>
          </Tooltip>
        );
      })}
    </>
  );
}
