"use client";

import React from "react";
import Link from "next/link";
import axios from "axios";
import { Input, Spin, Empty, App, Typography, Tag, Space } from "antd";
import {
  AppstoreOutlined,
  RightOutlined,
  SearchOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { getCBase } from "../../workspace/shared";

const { Text } = Typography;

type SignalRow = {
  signal: string;
  card_type: string;
  has_signal: boolean;
  cards: number;
  pages: number;
};
type Overview = { engine: string; total_pages: number; signals: SignalRow[] };

// Four parent categories the user thinks in terms of. The raw card_type is finer
// (tables split into desktop/mobile renders, CTAs into builder/header/sticky); we
// roll those up so the page reads the way the user reasons about components.
// Anything we haven't mapped lands in "Other" rather than being hidden.
const PARENT_OF: Record<string, string> = {
  fpo: "FPO",
  credit_card_fpo: "FPO",
  product_card: "Product card",
  table_widget: "Table",
  table_widget_mob: "Table",
  table_widget_desk: "Table",
  cta_builder: "CTA",
  header_cta: "CTA",
  sticky_header: "CTA",
};
const PARENT_ORDER = ["FPO", "Product card", "Table", "CTA", "Other"];
const parentOf = (ct: string) => PARENT_OF[ct] || "Other";

// Friendlier labels for the raw card_type tag shown on each sub-name row.
const CARD_TYPE_LABELS: Record<string, string> = {
  product_card: "product_card",
  table_widget: "table",
  table_widget_mob: "table · mobile",
  table_widget_desk: "table · desktop",
  carousel_card: "carousel",
  cta_builder: "cta_builder",
  header_cta: "header_cta",
  sticky_header: "sticky_header",
  fpo: "fpo",
  credit_card_fpo: "credit_card_fpo",
};
const cardTypeLabel = (ct: string) => CARD_TYPE_LABELS[ct] || ct || "(no type)";

// The one accent colour, used only as a thin line — same restrained treatment as
// the PID report.
const ACCENT = "#6366f1";

type Parent = {
  name: string;
  subs: SignalRow[]; // named (class-name) variants across all card_types in this parent
  noSub: SignalRow[]; // per-card_type buckets with no class name — worth reviewing
  cards: number;
  pages: number;
};

// Strip the family prefix off a signal so the sub-name reads cleanly. Signals look
// like "table:mkpl-market-table" / "fpo:featured-card" / "class:er-slide"; we show
// the part after the first colon, falling back to the whole token.
function subLabel(signal: string): string {
  const i = signal.indexOf(":");
  return i >= 0 ? signal.slice(i + 1) : signal;
}

function detailHref(row: SignalRow): string {
  const q = new URLSearchParams({
    engine: "deterministic",
    card_type: row.card_type,
  });
  if (row.has_signal) {
    q.set("signal", row.signal);
    q.set("match", "exact");
    q.set("mode", "signal");
  } else {
    q.set("mode", "none");
  }
  return `/content/workspace-det/components/signal?${q.toString()}`;
}

function ComponentsInner() {
  const { message } = App.useApp();
  const [overview, setOverview] = React.useState<Overview | null>(null);
  const [loading, setLoading] = React.useState(true);
  const [q, setQ] = React.useState("");
  const [openParents, setOpenParents] = React.useState<Set<string>>(new Set());

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getCBase()}/component-signals`, {
        params: { engine: "deterministic" },
      });
      setOverview(r.data);
    } catch {
      message.error("Could not load component list");
    } finally {
      setLoading(false);
    }
  }, [message]);

  React.useEffect(() => {
    load();
  }, [load]);

  // Roll the flat (card_type, signal) rows up into the four parent categories.
  const parents = React.useMemo<Parent[]>(() => {
    if (!overview) return [];
    const map = new Map<string, Parent>();
    for (const s of overview.signals) {
      const name = parentOf(s.card_type);
      let p = map.get(name);
      if (!p) {
        p = { name, subs: [], noSub: [], cards: 0, pages: 0 };
        map.set(name, p);
      }
      p.cards += s.cards;
      p.pages += s.pages;
      if (s.has_signal) p.subs.push(s);
      else p.noSub.push(s);
    }
    for (const p of map.values()) {
      p.subs.sort(
        (a, b) => b.pages - a.pages || b.cards - a.cards || a.signal.localeCompare(b.signal),
      );
      p.noSub.sort((a, b) => b.cards - a.cards);
    }
    return PARENT_ORDER.filter((n) => map.has(n)).map((n) => map.get(n)!);
  }, [overview]);

  const filtered = React.useMemo<Parent[]>(() => {
    const needle = q.trim().toLowerCase();
    if (!needle) return parents;
    return parents
      .map((p) => {
        if (p.name.toLowerCase().includes(needle)) return p;
        const subs = p.subs.filter(
          (s) =>
            s.signal.toLowerCase().includes(needle) ||
            s.card_type.toLowerCase().includes(needle),
        );
        const noSub = p.noSub.filter((s) => s.card_type.toLowerCase().includes(needle));
        if (subs.length === 0 && noSub.length === 0) return null;
        return { ...p, subs, noSub };
      })
      .filter((p): p is Parent => p !== null);
  }, [parents, q]);

  const searching = q.trim().length > 0;

  const toggle = (name: string) => {
    setOpenParents((prev) => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });
  };

  const totalSubs = overview?.signals.filter((s) => s.has_signal).length ?? 0;
  const noSubCount = overview?.signals.filter((s) => !s.has_signal).length ?? 0;

  return (
    <div>
      <Link
        href="/content/workspace-det"
        style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}
      >
        ← Back to workspace
      </Link>

      <div style={{ margin: "10px 0 18px" }}>
        <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>
          <AppstoreOutlined style={{ color: ACCENT, marginRight: 8 }} />
          Components
        </h1>
        <Text type="secondary" style={{ fontSize: 13 }}>
          The four component families we catalogue — FPO, Product card, Table, CTA — broken
          down by the sub-name we read from the page&rsquo;s markup (the DOM class token that
          decided the type, e.g. <code>mkpl-market-table</code>). Open a family, then click a
          sub-name to see every page it appears on and review the instances. A
          &ldquo;(no sub-name)&rdquo; row is where we couldn&rsquo;t read a class for the
          layout — those are worth a closer look.
        </Text>
      </div>

      <div
        style={{
          display: "flex",
          gap: 16,
          marginBottom: 16,
          flexWrap: "wrap",
          alignItems: "center",
        }}
      >
        <Input
          placeholder="Search a family or sub-name, e.g. Table or mkpl-market-table"
          value={q}
          onChange={(e) => setQ(e.target.value)}
          allowClear
          prefix={<SearchOutlined style={{ color: "#94a3b8" }} />}
          style={{ maxWidth: 420 }}
        />
        {overview && (
          <Space>
            <Tag>{parents.length} families</Tag>
            <Tag>{totalSubs} sub-names</Tag>
            {noSubCount > 0 && (
              <Tag color="warning">
                <WarningOutlined /> {noSubCount} without sub-name
              </Tag>
            )}
            <Tag>{overview.total_pages} pages</Tag>
          </Space>
        )}
      </div>

      {loading ? (
        <div style={{ textAlign: "center", padding: 60 }}>
          <Spin />
        </div>
      ) : !overview || parents.length === 0 ? (
        <Empty description="No catalogued deterministic pages yet" style={{ marginTop: 40 }} />
      ) : filtered.length === 0 ? (
        <Empty description="No families or sub-names match" style={{ marginTop: 40 }} />
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          {filtered.map((p) => {
            const open = searching || openParents.has(p.name);
            const noSubCards = p.noSub.reduce((n, s) => n + s.cards, 0);
            return (
              <div
                key={p.name}
                style={{
                  border: "1px solid #e8ebf2",
                  borderRadius: 12,
                  overflow: "hidden",
                  background: "#fff",
                }}
              >
                <button
                  onClick={() => toggle(p.name)}
                  style={{
                    width: "100%",
                    display: "flex",
                    alignItems: "center",
                    gap: 12,
                    padding: "14px 16px",
                    background: "none",
                    border: "none",
                    borderLeft: `2px solid ${ACCENT}`,
                    cursor: "pointer",
                    textAlign: "left",
                  }}
                >
                  <RightOutlined
                    style={{
                      fontSize: 12,
                      color: "#94a3b8",
                      transition: "transform .15s",
                      transform: open ? "rotate(90deg)" : "none",
                    }}
                  />
                  <span style={{ fontSize: 16, fontWeight: 700, color: "#1e1b4b" }}>
                    {p.name}
                  </span>
                  <span style={{ flex: 1 }} />
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    {p.subs.length} sub-name{p.subs.length === 1 ? "" : "s"}
                  </Text>
                  {noSubCards > 0 && (
                    <Tag color="warning" style={{ marginInlineEnd: 0 }}>
                      <WarningOutlined /> {noSubCards} no sub-name
                    </Tag>
                  )}
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    {p.cards} cards
                  </Text>
                </button>

                {open && (
                  <div style={{ borderTop: "1px solid #f1f3f9" }}>
                    {p.subs.map((s) => (
                      <Link
                        key={`${s.card_type}|${s.signal}`}
                        href={detailHref(s)}
                        className="component-sub-row"
                        style={{
                          display: "flex",
                          alignItems: "center",
                          gap: 12,
                          padding: "10px 16px 10px 30px",
                          borderTop: "1px solid #f6f7fb",
                          textDecoration: "none",
                          color: "inherit",
                        }}
                      >
                        <code style={{ fontSize: 13, color: "#334155", flex: 1 }}>
                          {subLabel(s.signal)}
                        </code>
                        <Tag style={{ marginInlineEnd: 0, fontSize: 11, color: "#64748b" }}>
                          {cardTypeLabel(s.card_type)}
                        </Tag>
                        <Tag style={{ marginInlineEnd: 0 }}>{s.pages} pages</Tag>
                        <Tag style={{ marginInlineEnd: 0 }}>{s.cards} cards</Tag>
                        <RightOutlined style={{ fontSize: 11, color: "#c7d2fe" }} />
                      </Link>
                    ))}
                    {p.noSub.map((s) => (
                      <Link
                        key={`nosub|${s.card_type}`}
                        href={detailHref(s)}
                        className="component-sub-row"
                        style={{
                          display: "flex",
                          alignItems: "center",
                          gap: 12,
                          padding: "10px 16px 10px 30px",
                          borderTop: "1px solid #f6f7fb",
                          textDecoration: "none",
                          color: "inherit",
                          background: "#fffbeb",
                        }}
                      >
                        <span style={{ flex: 1, display: "flex", alignItems: "center", gap: 8 }}>
                          <WarningOutlined style={{ color: "#d97706" }} />
                          <Text style={{ fontSize: 13, color: "#92400e" }}>
                            (no sub-name) — review extraction
                          </Text>
                        </span>
                        <Tag style={{ marginInlineEnd: 0, fontSize: 11, color: "#64748b" }}>
                          {cardTypeLabel(s.card_type)}
                        </Tag>
                        <Tag style={{ marginInlineEnd: 0 }}>{s.pages} pages</Tag>
                        <Tag style={{ marginInlineEnd: 0 }}>{s.cards} cards</Tag>
                        <RightOutlined style={{ fontSize: 11, color: "#fcd34d" }} />
                      </Link>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}

      <style jsx global>{`
        .component-sub-row:hover {
          background: #f8faff !important;
        }
      `}</style>
    </div>
  );
}

export default function ComponentsPage() {
  return <ComponentsInner />;
}
