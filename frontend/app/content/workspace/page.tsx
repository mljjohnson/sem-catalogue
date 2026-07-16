"use client";

import React from "react";
import { useRouter } from "next/navigation";
import axios from "axios";
import { Segmented, Spin, Empty, Tooltip, Input } from "antd";
import { StarFilled, SearchOutlined } from "@ant-design/icons";
import {
  getWBase, SectionCard, StatusFunnel,
} from "./shared";

type Region = "us" | "uk" | "ca" | "au" | "all";

type SectionsResponse = {
  target: number;
  region: string;
  totals: { sections: number; pages: number; goldens: number };
  sections: SectionCard[];
};

function ProgressRing({ value, target }: { value: number; target: number }) {
  const pct = Math.min(value / target, 1);
  const size = 52, stroke = 5, r = (size - stroke) / 2, c = 2 * Math.PI * r;
  const done = value >= target;
  const col = done ? "#15803d" : pct > 0 ? "#4338ca" : "#cbd5e1";
  return (
    <div style={{ position: "relative", width: size, height: size, flexShrink: 0 }}>
      <svg width={size} height={size}>
        <circle cx={size / 2} cy={size / 2} r={r} fill="none" stroke="#eef1f6" strokeWidth={stroke} />
        <circle
          cx={size / 2} cy={size / 2} r={r} fill="none" stroke={col} strokeWidth={stroke}
          strokeDasharray={c} strokeDashoffset={c * (1 - pct)} strokeLinecap="round"
          transform={`rotate(-90 ${size / 2} ${size / 2})`}
        />
      </svg>
      <div style={{
        position: "absolute", inset: 0, display: "flex", flexDirection: "column",
        alignItems: "center", justifyContent: "center", lineHeight: 1,
      }}>
        {done
          ? <StarFilled style={{ color: "#15803d", fontSize: 18 }} />
          : <><span style={{ fontSize: 14, fontWeight: 800, color: "#1e293b" }}>{value}</span>
             <span style={{ fontSize: 9, color: "#94a3b8" }}>/ {target}</span></>}
      </div>
    </div>
  );
}

function SectionTile({ s, onOpen }: { s: SectionCard; onOpen: () => void }) {
  return (
    <div
      onClick={onOpen}
      style={{
        background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14,
        padding: 18, cursor: "pointer", transition: "box-shadow .15s, transform .15s, border-color .15s",
        display: "flex", flexDirection: "column", gap: 14,
      }}
      onMouseEnter={(e) => { e.currentTarget.style.boxShadow = "0 8px 24px rgba(30,27,75,0.08)"; e.currentTarget.style.borderColor = "#c7d2fe"; e.currentTarget.style.transform = "translateY(-2px)"; }}
      onMouseLeave={(e) => { e.currentTarget.style.boxShadow = "none"; e.currentTarget.style.borderColor = "#e8ebf2"; e.currentTarget.style.transform = "none"; }}
    >
      <div style={{ display: "flex", alignItems: "center", gap: 14 }}>
        <ProgressRing value={s.goldens} target={s.target} />
        <div style={{ minWidth: 0, flex: 1 }}>
          <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
            {s.label}
          </div>
          <div style={{ fontSize: 12, color: "#94a3b8", marginTop: 2 }}>
            {s.total_pages} page{s.total_pages === 1 ? "" : "s"} · {s.goldens} perfect
          </div>
          <Tooltip title={`Cataloguing process: ${s.process.section_slug}${s.process.base_only ? " (base prompt)" : ` · route ${s.process.prompt_route}`}`}>
            <span style={{
              display: "inline-block", marginTop: 8, fontSize: 10, fontWeight: 600,
              color: "#6366f1", background: "#eef2ff", padding: "2px 8px", borderRadius: 6,
            }}>
              process: {s.process.section_slug}
            </span>
          </Tooltip>
        </div>
      </div>
      <StatusFunnel counts={s.status_counts} total={s.total_pages} compact />
    </div>
  );
}

// A row of single-select toggle chips (an "All" pill plus one per option).
function ChipFilter({
  label, options, value, onChange,
}: { label: string; options: string[]; value: string | null; onChange: (v: string | null) => void }) {
  if (options.length === 0) return null;
  const chip = (active: boolean): React.CSSProperties => ({
    fontSize: 12, fontWeight: 600, cursor: "pointer", padding: "3px 11px",
    borderRadius: 999, border: "1px solid",
    borderColor: active ? "#4338ca" : "#e2e8f0",
    color: active ? "#fff" : "#475569",
    background: active ? "#4338ca" : "#fff",
    transition: "all .12s",
  });
  return (
    <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
      <span style={{ fontSize: 11, fontWeight: 700, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4, minWidth: 64 }}>
        {label}
      </span>
      <span style={chip(value === null)} onClick={() => onChange(null)}>All</span>
      {options.map((opt) => (
        <span key={opt} style={chip(value === opt)} onClick={() => onChange(value === opt ? null : opt)}>
          {opt}
        </span>
      ))}
    </div>
  );
}

export default function WorkspaceDashboard() {
  const router = useRouter();
  const [region, setRegion] = React.useState<Region>("us");
  const [data, setData] = React.useState<SectionsResponse | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [q, setQ] = React.useState("");
  const [vFilter, setVFilter] = React.useState<string | null>(null);
  const [ptFilter, setPtFilter] = React.useState<string | null>(null);

  const load = React.useCallback(async (rg: Region) => {
    setLoading(true);
    try {
      const r = await axios.get(`${getWBase()}/sections`, { params: { region: rg } });
      setData(r.data);
    } catch {
      setData(null);
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { load(region); }, [region, load]);

  const open = (s: SectionCard) => {
    const params = new URLSearchParams({ v: s.vertical || "", pt: s.page_type || "", region });
    router.push(`/content/workspace/section?${params.toString()}`);
  };

  // Reset filters when switching region (the option set changes per region).
  React.useEffect(() => { setVFilter(null); setPtFilter(null); }, [region]);

  const allSections = data?.sections || [];

  // Only surface a filter chip when that vertical / page type spans at least
  // MIN_PAGES pages (summed across its sections). Keeps the bar focused on the
  // verticals/page types that are actually worth catalogue effort.
  const MIN_PAGES = 40;
  const optionsByPages = React.useCallback(
    (pick: (s: SectionCard) => string | null) => {
      const totals = new Map<string, number>();
      for (const s of allSections) {
        const key = pick(s);
        if (!key) continue;
        totals.set(key, (totals.get(key) || 0) + s.total_pages);
      }
      return Array.from(totals.entries())
        .filter(([, n]) => n >= MIN_PAGES)
        .map(([k]) => k)
        .sort();
    },
    [allSections],
  );
  const verticalOptions = React.useMemo(() => optionsByPages((s) => s.vertical), [optionsByPages]);
  const pageTypeOptions = React.useMemo(() => optionsByPages((s) => s.page_type), [optionsByPages]);

  const sections = allSections.filter((s) =>
    (!q.trim() || s.label.toLowerCase().includes(q.trim().toLowerCase())) &&
    (vFilter === null || s.vertical === vFilter) &&
    (ptFilter === null || s.page_type === ptFilter)
  );

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between", gap: 16, flexWrap: "wrap", marginBottom: 20 }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>Sections</h1>
          <p style={{ margin: "4px 0 0", color: "#64748b", fontSize: 13 }}>
            Drive each section to <strong>{data?.target ?? 10} perfect pages</strong>. Perfect = frozen golden.
          </p>
        </div>
        {data && (
          <div style={{ display: "flex", gap: 22, alignItems: "center" }}>
            <Summary n={data.totals.goldens} label="goldens" />
            <Summary n={data.totals.pages} label="pages" />
            <Summary n={data.totals.sections} label="sections" />
          </div>
        )}
      </div>

      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 18, flexWrap: "wrap" }}>
        <Segmented
          value={region}
          onChange={(v) => setRegion(v as Region)}
          options={[
            { label: "US", value: "us" }, { label: "UK", value: "uk" },
            { label: "CA", value: "ca" }, { label: "AU", value: "au" },
            { label: "All", value: "all" },
          ]}
        />
        <Input
          allowClear prefix={<SearchOutlined />} placeholder="Filter sections"
          value={q} onChange={(e) => setQ(e.target.value)} style={{ width: 240 }}
        />
      </div>

      <div style={{ display: "flex", flexDirection: "column", gap: 10, marginBottom: 18 }}>
        <ChipFilter label="Vertical" options={verticalOptions} value={vFilter} onChange={setVFilter} />
        <ChipFilter label="Page type" options={pageTypeOptions} value={ptFilter} onChange={setPtFilter} />
      </div>

      {loading && !data ? (
        <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>
      ) : sections.length === 0 ? (
        <Empty description="No sections in this region" style={{ padding: 60 }} />
      ) : (
        <div style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))",
          gap: 16,
          opacity: loading ? 0.6 : 1,
        }}>
          {sections.map((s) => <SectionTile key={s.key} s={s} onOpen={() => open(s)} />)}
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
