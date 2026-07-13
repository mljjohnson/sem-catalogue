"use client";

import React from "react";
import Link from "next/link";
import axios from "axios";
import { Segmented, Spin, Empty, Tag, Tooltip, Alert, Typography } from "antd";
import { AppstoreOutlined, TableOutlined, CreditCardOutlined } from "@ant-design/icons";
import { getWBase } from "../../workspace/shared";

const { Text } = Typography;

type Region = "us" | "uk" | "ca" | "au" | "all";
type Engine = "all" | "deterministic";

type VerticalCoverage = { vertical: string; cards: number; pages: number };
type Component = {
  key: string;
  category: string;
  label: string;
  description: string;
  dom_signal: string;
  total_cards: number;
  pages: number;
  verticals: VerticalCoverage[];
};
type CapabilitiesResponse = {
  engine: string;
  region: string;
  pages_with_cards: number;
  all_verticals: string[];
  components: Component[];
};

// Stable display order + an icon per category.
const CATEGORY_ORDER = ["Tables", "Product cards", "Carousels", "FPOs", "CTA blocks", "Other"];
const CATEGORY_ICON: Record<string, React.ReactNode> = {
  Tables: <TableOutlined />,
  "Product cards": <AppstoreOutlined />,
  Carousels: <AppstoreOutlined />,
  FPOs: <CreditCardOutlined />,
  "CTA blocks": <AppstoreOutlined />,
  Other: <AppstoreOutlined />,
};

// A soft colour per vertical so the same section reads consistently across cards.
const VERT_COLORS = ["purple", "geekblue", "cyan", "green", "gold", "magenta", "volcano", "blue", "lime"];
function vertColor(v: string, all: string[]): string {
  const i = Math.max(0, all.indexOf(v));
  return VERT_COLORS[i % VERT_COLORS.length];
}

function ComponentCard({ c, allVerts }: { c: Component; allVerts: string[] }) {
  const covered = c.total_cards > 0;
  return (
    <div style={{
      background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14,
      padding: 18, display: "flex", flexDirection: "column", gap: 12,
      opacity: covered ? 1 : 0.62,
    }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 10 }}>
        <div style={{ minWidth: 0 }}>
          <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b" }}>{c.label}</div>
          <code style={{ fontSize: 11, color: "#7c3aed", background: "#f5f3ff", padding: "1px 6px", borderRadius: 5 }}>
            {c.key}
          </code>
        </div>
        <div style={{ textAlign: "right", flexShrink: 0 }}>
          <div style={{ fontSize: 20, fontWeight: 800, color: covered ? "#1e1b4b" : "#cbd5e1" }}>{c.total_cards}</div>
          <div style={{ fontSize: 10, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>cards</div>
        </div>
      </div>

      <div style={{ fontSize: 12, color: "#64748b", lineHeight: 1.5 }}>{c.description}</div>

      {c.dom_signal && (
        <Tooltip title="How the extractor recognises this component in the DOM">
          <div style={{ fontSize: 10.5, color: "#94a3b8", fontFamily: "monospace", lineHeight: 1.4 }}>
            ⌖ {c.dom_signal}
          </div>
        </Tooltip>
      )}

      <div style={{ borderTop: "1px solid #f1f5f9", paddingTop: 10 }}>
        {covered ? (
          <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
            {c.verticals.map((v) => (
              <Tooltip key={v.vertical} title={`${v.cards} cards across ${v.pages} page${v.pages === 1 ? "" : "s"}`}>
                <Tag color={vertColor(v.vertical, allVerts)} style={{ marginInlineEnd: 0 }}>
                  {v.vertical} · {v.cards}
                </Tag>
              </Tooltip>
            ))}
          </div>
        ) : (
          <Text type="secondary" style={{ fontSize: 12 }}>Not yet seen in any catalogued page</Text>
        )}
      </div>
    </div>
  );
}

export default function CapabilityMapPage() {
  const [engine, setEngine] = React.useState<Engine>("all");
  const [region, setRegion] = React.useState<Region>("all");
  const [data, setData] = React.useState<CapabilitiesResponse | null>(null);
  const [loading, setLoading] = React.useState(false);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getWBase()}/capabilities`, { params: { engine, region } });
      setData(r.data);
    } catch {
      setData(null);
    } finally {
      setLoading(false);
    }
  }, [engine, region]);

  React.useEffect(() => { load(); }, [load]);

  const components = data?.components || [];
  const allVerts = data?.all_verticals || [];

  // Group components by category, preserving CATEGORY_ORDER then any extras.
  const byCategory = React.useMemo(() => {
    const m = new Map<string, Component[]>();
    for (const c of components) {
      if (!m.has(c.category)) m.set(c.category, []);
      m.get(c.category)!.push(c);
    }
    const cats = Array.from(m.keys()).sort((a, b) => {
      const ia = CATEGORY_ORDER.indexOf(a), ib = CATEGORY_ORDER.indexOf(b);
      return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
    });
    return cats.map((cat) => [cat, m.get(cat)!] as const);
  }, [components]);

  return (
    <div>
      <Link href="/content/workspace-det" style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>
        ← All sections
      </Link>

      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between", gap: 16, flexWrap: "wrap", margin: "10px 0 16px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>Capability map</h1>
          <p style={{ margin: "4px 0 0", color: "#64748b", fontSize: 13 }}>
            The component families the deterministic extractor can catalogue, and the sections we&apos;ve actually seen them in.
          </p>
        </div>
        {data && (
          <div style={{ display: "flex", gap: 22, alignItems: "center" }}>
            <Summary n={components.filter((c) => c.total_cards > 0).length} label="components seen" />
            <Summary n={data.pages_with_cards} label="pages with cards" />
            <Summary n={allVerts.length} label="sections" />
          </div>
        )}
      </div>

      <Alert
        type="info" showIcon style={{ marginBottom: 16 }}
        message="What this shows"
        description={
          <span style={{ fontSize: 12.5 }}>
            The deterministic engine reuses the same DOM component-gathering as the LLM pipeline, so a component
            observed by either engine is deterministically catalogue-able. By default coverage spans <strong>both</strong> engines;
            switch to <strong>Deterministic only</strong> to see coverage from no-LLM runs alone.
          </span>
        }
      />

      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 20, flexWrap: "wrap" }}>
        <Segmented
          value={engine}
          onChange={(v) => setEngine(v as Engine)}
          options={[{ label: "All engines", value: "all" }, { label: "Deterministic only", value: "deterministic" }]}
        />
        <Segmented
          value={region}
          onChange={(v) => setRegion(v as Region)}
          options={[
            { label: "All", value: "all" }, { label: "US", value: "us" }, { label: "UK", value: "uk" },
            { label: "CA", value: "ca" }, { label: "AU", value: "au" },
          ]}
        />
      </div>

      {loading && !data ? (
        <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>
      ) : components.length === 0 ? (
        <Empty description="No coverage data" style={{ padding: 60 }} />
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 28, opacity: loading ? 0.6 : 1 }}>
          {byCategory.map(([cat, comps]) => (
            <div key={cat}>
              <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 12 }}>
                <span style={{ color: "#7c3aed", fontSize: 16 }}>{CATEGORY_ICON[cat] || <AppstoreOutlined />}</span>
                <h2 style={{ margin: 0, fontSize: 16, fontWeight: 700, color: "#1e1b4b" }}>{cat}</h2>
                <span style={{ fontSize: 12, color: "#94a3b8" }}>
                  {comps.length} component{comps.length === 1 ? "" : "s"}
                </span>
              </div>
              <div style={{
                display: "grid",
                gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))",
                gap: 16,
              }}>
                {comps.map((c) => <ComponentCard key={c.key} c={c} allVerts={allVerts} />)}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

function Summary({ n, label }: { n: number; label: string }) {
  return (
    <div style={{ textAlign: "center" }}>
      <div style={{ fontSize: 22, fontWeight: 800, color: "#1e1b4b" }}>{n}</div>
      <div style={{ fontSize: 11, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>{label}</div>
    </div>
  );
}
