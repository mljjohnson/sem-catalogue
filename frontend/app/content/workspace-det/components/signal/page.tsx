"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import axios from "axios";
import { Spin, Empty, App, Typography, Tag, Table, Button } from "antd";
import {
  AppstoreOutlined,
  ExportOutlined,
  LinkOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import { getCBase, urlLabel } from "../../../workspace/shared";

const { Text } = Typography;

type CardInstance = {
  position: number | null;
  item_id: string;
  product_name: string;
  brand_name: string;
  card_type: string;
  widget_signal: string;
  cta_text: string;
};
type PageRow = {
  run_id: number;
  url: string;
  vertical: string | null;
  page_type: string | null;
  n_matched: number;
  signals: string[];
  card_types: string[];
  cards?: CardInstance[];
};
type Drill = {
  engine: string;
  signal: string;
  card_type: string;
  no_signal: boolean;
  match: string;
  page_count: number;
  pages: PageRow[];
};

const FAMILY_LABELS: Record<string, string> = {
  product_card: "Product cards",
  table_widget: "Tables",
  table_widget_mob: "Tables (mobile)",
  table_widget_desk: "Tables (desktop)",
  carousel_card: "Carousel cards",
  cta_builder: "CTA builders",
  header_cta: "Header CTAs",
  sticky_header: "Sticky headers",
  fpo: "FPOs",
  credit_card_fpo: "Credit-card FPOs",
};
const labelFor = (ct: string) => FAMILY_LABELS[ct] || ct || "component";

function runPath(p: PageRow): string {
  const q = new URLSearchParams({
    id: String(p.run_id),
    v: p.vertical || "",
    pt: p.page_type || "",
    region: "us",
  });
  return `/content/workspace-det/run?${q.toString()}`;
}

function InstanceTable({ cards }: { cards: CardInstance[] }) {
  if (!cards || cards.length === 0) {
    return <Text type="secondary" style={{ fontSize: 12 }}>No per-card detail.</Text>;
  }
  const cols: ColumnsType<CardInstance> = [
    { title: "#", dataIndex: "position", key: "position", width: 50,
      render: (p: number | null) => p ?? "—" },
    { title: "Item ID", dataIndex: "item_id", key: "item_id", width: 110,
      render: (v: string) => v ? <code style={{ fontSize: 12 }}>{v}</code> : <Text type="secondary">—</Text> },
    { title: "Product", dataIndex: "product_name", key: "product_name",
      render: (v: string, r: CardInstance) => (
        <span>
          <Text style={{ fontSize: 13 }}>{v || "—"}</Text>
          {r.brand_name && <Text type="secondary" style={{ fontSize: 12 }}> · {r.brand_name}</Text>}
        </span>
      ) },
    { title: "CTA", dataIndex: "cta_text", key: "cta_text", width: 140,
      render: (v: string) => v ? <Tag>{v}</Tag> : <Text type="secondary">—</Text> },
    { title: "Signal", dataIndex: "widget_signal", key: "widget_signal",
      render: (v: string) => v
        ? <code style={{ fontSize: 11, color: "#64748b" }}>{v}</code>
        : <Text type="warning" style={{ fontSize: 12 }}><WarningOutlined /> none</Text> },
  ];
  return (
    <Table<CardInstance>
      rowKey={(r: CardInstance) => `${r.position}-${r.item_id}-${r.widget_signal}`}
      size="small"
      pagination={false}
      dataSource={cards}
      columns={cols}
      style={{ margin: "4px 0" }}
    />
  );
}

function SignalDetailInner() {
  const { message } = App.useApp();
  const sp = useSearchParams();
  const engine = sp.get("engine") || "deterministic";
  const cardType = sp.get("card_type") || "";
  const signal = sp.get("signal") || "";
  const mode = sp.get("mode") || (signal ? "signal" : "none");
  const match = sp.get("match") || "exact";

  const [drill, setDrill] = React.useState<Drill | null>(null);
  const [loading, setLoading] = React.useState(true);

  const isNone = mode === "none";

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const params: Record<string, string | boolean> = {
        engine,
        card_type: cardType,
        include_cards: true,
      };
      if (isNone) params.no_signal = true;
      else {
        params.signal = signal;
        params.match = match;
      }
      const r = await axios.get(`${getCBase()}/component-signals`, { params });
      setDrill(r.data);
    } catch {
      message.error("Could not load component instances");
    } finally {
      setLoading(false);
    }
  }, [engine, cardType, signal, match, isNone, message]);

  React.useEffect(() => {
    load();
  }, [load]);

  const heading = isNone
    ? `${labelFor(cardType)} — (no sub-name)`
    : signal;

  const columns: ColumnsType<PageRow> = [
    {
      title: "Page",
      dataIndex: "url",
      key: "url",
      render: (u: string, row: PageRow) => (
        <span style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <Text style={{ fontSize: 13 }}>{urlLabel(u)}</Text>
          {row.vertical && <Tag color="purple" style={{ marginInlineEnd: 0 }}>{row.vertical}</Tag>}
          {row.page_type && <Tag style={{ marginInlineEnd: 0 }}>{row.page_type}</Tag>}
        </span>
      ),
    },
    { title: "Instances", dataIndex: "n_matched", key: "n_matched", width: 100, align: "right" },
    {
      title: "",
      key: "open",
      width: 220,
      render: (_: unknown, row: PageRow) => (
        <span style={{ display: "flex", gap: 14, justifyContent: "flex-end" }}>
          <Link href={runPath(row)} style={{ fontSize: 12, color: "#7c3aed" }}>
            Open run <ExportOutlined style={{ fontSize: 10 }} />
          </Link>
          <a
            href={row.url}
            target="_blank"
            rel="noreferrer"
            style={{ fontSize: 12, color: "#0284c7" }}
          >
            Open page <LinkOutlined style={{ fontSize: 10 }} />
          </a>
        </span>
      ),
    },
  ];

  return (
    <div>
      <Link
        href="/content/workspace-det/components"
        style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}
      >
        ← All components
      </Link>

      <div style={{ margin: "10px 0 18px" }}>
        <h1 style={{ margin: 0, fontSize: 22, fontWeight: 800, color: "#1e1b4b" }}>
          <AppstoreOutlined style={{ color: "#7c3aed", marginRight: 8 }} />
          {isNone ? labelFor(cardType) : <code style={{ fontSize: 20 }}>{heading}</code>}
        </h1>
        <div style={{ display: "flex", gap: 8, marginTop: 8, alignItems: "center", flexWrap: "wrap" }}>
          {cardType && <Tag color="purple">{labelFor(cardType)}</Tag>}
          {isNone ? (
            <Tag color="warning"><WarningOutlined /> no sub-name</Tag>
          ) : (
            <Tag>match: {match}</Tag>
          )}
          {drill && <Tag>{drill.page_count} page(s)</Tag>}
        </div>
        <Text type="secondary" style={{ fontSize: 13, display: "block", marginTop: 8 }}>
          {isNone
            ? "Pages with cards in this family that carry no widget_signal — the extractor couldn't fingerprint the layout. Review the instances and open the run or live page to confirm they were catalogued correctly."
            : "Every catalogued page where this component layout appears. Expand a row to see the individual card instances, then open the run to review the extraction or the live page to compare."}
        </Text>
      </div>

      {loading ? (
        <div style={{ textAlign: "center", padding: 60 }}>
          <Spin />
        </div>
      ) : !drill || drill.pages.length === 0 ? (
        <Empty description="No catalogued pages match" style={{ marginTop: 40 }} />
      ) : (
        <Table<PageRow>
          rowKey="run_id"
          size="small"
          dataSource={drill.pages}
          columns={columns}
          pagination={{ pageSize: 25, hideOnSinglePage: true, showSizeChanger: true }}
          expandable={{
            expandedRowRender: (row: PageRow) => <InstanceTable cards={row.cards || []} />,
            rowExpandable: (row: PageRow) => (row.n_matched || 0) > 0,
          }}
        />
      )}
    </div>
  );
}

export default function SignalDetailPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 60 }}><Spin /></div>}>
      <SignalDetailInner />
    </Suspense>
  );
}
