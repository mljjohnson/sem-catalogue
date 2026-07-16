"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import axios from "axios";
import { Segmented, Spin, Empty, Tooltip, Input, Alert, Button, App, Space } from "antd";
import { SearchOutlined, ThunderboltOutlined, ReloadOutlined, DownOutlined, RightOutlined } from "@ant-design/icons";
import {
  getWBase, SectionCard, StatusFunnel, groupCounts,
} from "../workspace/shared";

type Region = "us" | "uk" | "ca" | "au" | "all";

type SectionsResponse = {
  target: number;
  region: string;
  engine: string;
  totals: { sections: number; pages: number; goldens: number; catalogued: number };
  sections: SectionCard[];
};

// For the deterministic engine "perfect/golden" doesn't apply — what matters is
// coverage: of the pages in a section, how many have a successful deterministic
// run. Derive that from the status groups (everything that isn't to-do).
function coverageOf(s: SectionCard): { covered: number; pct: number } {
  const g = groupCounts(s.status_counts);
  const covered = g.catalogued + g.needs_fix + g.clean + g.approved + g.perfect;
  // "No products" pages are resolved — there's nothing left to catalogue — so
  // they count toward progress even though they aren't "catalogued".
  const resolved = covered + g.no_products;
  const pct = s.total_pages ? resolved / s.total_pages : 0;
  return { covered, pct };
}

function CoverageRing({ pct }: { pct: number }) {
  const size = 52, stroke = 5, r = (size - stroke) / 2, c = 2 * Math.PI * r;
  const done = pct >= 1;
  const col = done ? "#15803d" : pct > 0 ? "#7c3aed" : "#cbd5e1";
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
        <span style={{ fontSize: 13, fontWeight: 800, color: "#1e293b" }}>{Math.round(pct * 100)}</span>
        <span style={{ fontSize: 9, color: "#94a3b8" }}>%</span>
      </div>
    </div>
  );
}

function SectionTile({
  s, href, onCatalogue, onRecatalogue, busyRemaining, busyRecat,
}: {
  s: SectionCard;
  href: string;
  onCatalogue: () => void;
  onRecatalogue: () => void;
  busyRemaining: boolean;
  busyRecat: boolean;
}) {
  const { covered, pct } = coverageOf(s);
  const remaining = groupCounts(s.status_counts).todo;
  return (
    <div
      style={{
        background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14,
        padding: 18, transition: "box-shadow .15s, transform .15s, border-color .15s",
        display: "flex", flexDirection: "column", gap: 14,
      }}
      onMouseEnter={(e) => { e.currentTarget.style.boxShadow = "0 8px 24px rgba(124,58,237,0.10)"; e.currentTarget.style.borderColor = "#ddd6fe"; e.currentTarget.style.transform = "translateY(-2px)"; }}
      onMouseLeave={(e) => { e.currentTarget.style.boxShadow = "none"; e.currentTarget.style.borderColor = "#e8ebf2"; e.currentTarget.style.transform = "none"; }}
    >
      {/* Real <a> so the tile supports middle-click / cmd-click / right-click
          "open in new tab"; normal click still does SPA navigation. The action
          buttons live OUTSIDE the link so they never trigger navigation. */}
      <Link href={href} style={{ display: "flex", flexDirection: "column", gap: 14, color: "inherit", textDecoration: "none", cursor: "pointer" }}>
        <div style={{ display: "flex", alignItems: "center", gap: 14 }}>
          <CoverageRing pct={pct} />
          <div style={{ minWidth: 0, flex: 1 }}>
            <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
              {s.label}
            </div>
            <div style={{ fontSize: 12, color: "#94a3b8", marginTop: 2 }}>
              {s.total_pages} page{s.total_pages === 1 ? "" : "s"} · {covered} catalogued
            </div>
            <Tooltip title={`Cataloguing process: ${s.process.section_slug}`}>
              <span style={{
                display: "inline-block", marginTop: 8, fontSize: 10, fontWeight: 600,
                color: "#7c3aed", background: "#f5f3ff", padding: "2px 8px", borderRadius: 6,
              }}>
                process: {s.process.section_slug}
              </span>
            </Tooltip>
          </div>
        </div>
        <StatusFunnel counts={s.status_counts} total={s.total_pages} compact />
      </Link>
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
        <Button
          size="small"
          icon={<ThunderboltOutlined />}
          disabled={remaining === 0}
          loading={busyRemaining}
          onClick={(e) => { e.stopPropagation(); onCatalogue(); }}
        >
          {remaining === 0 ? "All catalogued" : `Catalogue remaining (${remaining})`}
        </Button>
        <Tooltip title="Re-run the extractor on every page in this sub-section, including ones already catalogued or approved.">
          <Button
            size="small"
            type="text"
            icon={<ReloadOutlined />}
            disabled={s.total_pages === 0}
            loading={busyRecat}
            onClick={(e) => { e.stopPropagation(); onRecatalogue(); }}
          >
            Re-catalogue all
          </Button>
        </Tooltip>
      </div>
    </div>
  );
}

function ChipFilter({
  label, options, value, onChange,
}: { label: string; options: string[]; value: string | null; onChange: (v: string | null) => void }) {
  if (options.length === 0) return null;
  const chip = (active: boolean): React.CSSProperties => ({
    fontSize: 12, fontWeight: 600, cursor: "pointer", padding: "3px 11px",
    borderRadius: 999, border: "1px solid",
    borderColor: active ? "#7c3aed" : "#e2e8f0",
    color: active ? "#fff" : "#475569",
    background: active ? "#7c3aed" : "#fff",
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

function DeterministicWorkspaceDashboardInner() {
  const router = useRouter();
  const sp = useSearchParams();
  const { message, modal } = App.useApp();
  // Filters are seeded from the URL query so that browser-back (and the section
  // page's "← All sections" link, via the ?return= param) restore exactly what
  // you were looking at instead of resetting to defaults.
  //
  // Default region "all" so UK/CA/AU pages are visible out of the box. They live
  // in the inventory with full metadata but (unlike US) haven't been catalogued
  // yet; defaulting to US silently hid them behind the region toggle.
  const [region, setRegion] = React.useState<Region>((sp.get("region") as Region) || "all");
  const [data, setData] = React.useState<SectionsResponse | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [q, setQ] = React.useState(sp.get("q") || "");
  const [vFilter, setVFilter] = React.useState<string | null>(sp.get("v"));
  const [ptFilter, setPtFilter] = React.useState<string | null>(sp.get("pt"));
  // "grouped" = sub-section tiles grouped under section (vertical) headers with
  // section-level catalogue actions; "flat" = the old single grid.
  const [view, setView] = React.useState<"grouped" | "flat">(sp.get("view") === "flat" ? "flat" : "grouped");
  const [collapsed, setCollapsed] = React.useState<Set<string>>(new Set());
  // Sections with fewer than this many pages are tucked under a collapsed "Other"
  // group so the long tail of tiny verticals doesn't dominate the page.
  const SMALL_SECTION_MAX = 40;
  const [otherOpen, setOtherOpen] = React.useState(false);

  const load = React.useCallback(async (rg: Region) => {
    setLoading(true);
    try {
      const r = await axios.get(`${getWBase()}/sections`, { params: { region: rg, engine: "deterministic" } });
      setData(r.data);
    } catch {
      setData(null);
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { load(region); }, [region, load]);

  // The current filter state encoded as a query string (empty when everything is
  // at its default). Drives both URL persistence and the ?return= param we hand
  // to the section page so its back-link can restore these filters.
  const filtersQuery = React.useCallback(() => {
    const p = new URLSearchParams();
    if (region !== "all") p.set("region", region);
    if (q.trim()) p.set("q", q.trim());
    if (vFilter) p.set("v", vFilter);
    if (ptFilter) p.set("pt", ptFilter);
    if (view !== "grouped") p.set("view", view);
    return p.toString();
  }, [region, q, vFilter, ptFilter, view]);

  // Keep the URL in sync with the filters (replace, not push, so we don't spam
  // history — but the current history entry's URL updates, so browser-back lands
  // here with the filters intact).
  React.useEffect(() => {
    const qs = filtersQuery();
    const current = typeof window !== "undefined" ? window.location.search.replace(/^\?/, "") : "";
    if (current !== qs) {
      router.replace(qs ? `/content/workspace-det?${qs}` : "/content/workspace-det", { scroll: false });
    }
  }, [filtersQuery, router]);

  const sectionHref = React.useCallback((s: SectionCard) => {
    const params = new URLSearchParams({ v: s.vertical || "", pt: s.page_type || "", region });
    const ret = filtersQuery();
    if (ret) params.set("return", ret);
    return `/content/workspace-det/section?${params.toString()}`;
  }, [region, filtersQuery]);

  // Tracks which button is mid-request (its busyKey) so we can show a spinner on
  // just that one.
  const [catBusy, setCatBusy] = React.useState<string | null>(null);

  // Enqueue pages for cataloguing in a scope.
  //   scope === null            → the whole region (global buttons)
  //   { vertical }              → a whole section / vertical (section header)
  //   { vertical, page_type }   → a single sub-section (tile)
  // mode === "remaining" → untried + previously-failed only.
  // mode === "all"       → every page in scope (full re-catalogue).
  // Handles the backend's "needs_confirm" reply (>150 pages) by asking first.
  const runCatalogue = React.useCallback(
    async (
      scope: { vertical?: string; page_type?: string } | null,
      busyKey: string,
      label: string,
      mode: "remaining" | "all",
      confirmed = false,
    ) => {
      const body: Record<string, unknown> = {
        region, engine: "deterministic", confirm: confirmed, mode,
      };
      if (scope?.vertical !== undefined) body.vertical = scope.vertical;
      if (scope?.page_type !== undefined) body.page_type = scope.page_type;
      const verb = mode === "all" ? "Re-catalogue" : "Catalogue";
      setCatBusy(busyKey);
      try {
        const r = await axios.post(`${getWBase()}/sections/catalogue-remaining`, body);
        const d = r.data || {};
        if (d.needs_confirm) {
          setCatBusy(null);
          modal.confirm({
            title: `${verb} ${d.remaining} pages?`,
            content: `This will queue ${d.remaining} ${label} for the deterministic engine. They process in the background — you can keep working.`,
            okText: "Queue them",
            onOk: () => runCatalogue(scope, busyKey, label, mode, true),
          });
          return;
        }
        const queued = d.queued || 0;
        if (queued === 0) {
          message.info(
            mode === "all"
              ? "Nothing to queue — everything is already in flight."
              : "Nothing to queue — everything is already catalogued or in flight.",
          );
        } else {
          message.success(
            `Queued ${queued} page${queued === 1 ? "" : "s"} for ${mode === "all" ? "re-cataloguing" : "cataloguing"}.`,
          );
        }
        await load(region);
      } catch {
        message.error("Failed to queue cataloguing.");
      } finally {
        setCatBusy(null);
      }
    },
    [region, load, message, modal],
  );

  // A sub-section tile's scope (both vertical + page_type).
  const tileScope = (s: SectionCard) => ({ vertical: s.vertical || "", page_type: s.page_type || "" });

  // Changing region clears the vertical/page-type chips (their options differ by
  // region). Skip the very first run so filters restored from the URL survive
  // the initial mount.
  const firstRegionRun = React.useRef(true);
  React.useEffect(() => {
    if (firstRegionRun.current) { firstRegionRun.current = false; return; }
    setVFilter(null);
    setPtFilter(null);
  }, [region]);

  const allSections = data?.sections || [];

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

  // Total still-to-do across every section in this region (untried + failed).
  // Drives the global button label. Uses the unfiltered list so the count
  // reflects the whole region, matching the server's region-wide enqueue.
  const totalRemaining = allSections.reduce((acc, s) => acc + groupCounts(s.status_counts).todo, 0);

  // Group the (filtered) sub-section tiles under their vertical = a "section".
  // Sorted so the section with the most still-to-do floats to the top.
  const grouped = React.useMemo(() => {
    const m = new Map<string, SectionCard[]>();
    for (const s of sections) {
      const key = s.vertical || "—";
      const arr = m.get(key);
      if (arr) arr.push(s);
      else m.set(key, [s]);
    }
    return Array.from(m.entries())
      .map(([vertical, subs]) => {
        const total_pages = subs.reduce((a, s) => a + s.total_pages, 0);
        const remaining = subs.reduce((a, s) => a + groupCounts(s.status_counts).todo, 0);
        const covered = subs.reduce((a, s) => a + coverageOf(s).covered, 0);
        return { vertical, subs, total_pages, remaining, covered };
      })
      .sort((a, b) => b.remaining - a.remaining || b.total_pages - a.total_pages || a.vertical.localeCompare(b.vertical));
  }, [sections]);

  const toggleCollapse = (vertical: string) =>
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(vertical)) next.delete(vertical);
      else next.add(vertical);
      return next;
    });

  // Big sections render normally; the long tail of small ones (< SMALL_SECTION_MAX
  // pages) is tucked under a collapsed "Other" group.
  const bigGroups = grouped.filter((g) => g.total_pages >= SMALL_SECTION_MAX);
  const smallGroups = grouped.filter((g) => g.total_pages < SMALL_SECTION_MAX);
  const smallGroupsPages = smallGroups.reduce((a, g) => a + g.total_pages, 0);

  const renderGroup = (g: { vertical: string; subs: SectionCard[]; total_pages: number; remaining: number; covered: number }) => {
    // A vertical-scoped section only catalogues correctly when it has a real
    // vertical; the "—" (null vertical) group can't be scoped, so we hide its
    // section-level buttons (its tiles still work individually).
    const realVertical = g.vertical !== "—";
    const isCollapsed = collapsed.has(g.vertical);
    return (
      <div key={g.vertical}>
        <div style={{
          display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap",
          padding: "10px 14px", background: "#faf8ff", border: "1px solid #ece8fb",
          borderRadius: 12, marginBottom: 12,
        }}>
          <span
            onClick={() => toggleCollapse(g.vertical)}
            style={{ cursor: "pointer", display: "inline-flex", alignItems: "center", gap: 8 }}
          >
            {isCollapsed ? <RightOutlined /> : <DownOutlined />}
            <span style={{ fontSize: 16, fontWeight: 800, color: "#1e1b4b" }}>{g.vertical}</span>
          </span>
          <span style={{ fontSize: 12, color: "#94a3b8" }}>
            {g.subs.length} sub-section{g.subs.length === 1 ? "" : "s"} · {g.total_pages} page{g.total_pages === 1 ? "" : "s"} · {g.covered} catalogued
          </span>
          {realVertical && (
            <Space style={{ marginLeft: "auto" }}>
              <Button
                size="small" type="primary" icon={<ThunderboltOutlined />}
                disabled={g.remaining === 0}
                loading={catBusy === `sec:${g.vertical}`}
                onClick={() => runCatalogue({ vertical: g.vertical }, `sec:${g.vertical}`, `${g.vertical} pages`, "remaining")}
              >
                {g.remaining === 0 ? "All catalogued" : `Catalogue section (${g.remaining})`}
              </Button>
              <Tooltip title="Re-run the extractor on every page in this section, including ones already catalogued or approved.">
                <Button
                  size="small" icon={<ReloadOutlined />}
                  disabled={g.total_pages === 0}
                  loading={catBusy === `sec:${g.vertical}:all`}
                  onClick={() => runCatalogue({ vertical: g.vertical }, `sec:${g.vertical}:all`, `${g.vertical} pages`, "all")}
                >
                  Re-catalogue section
                </Button>
              </Tooltip>
            </Space>
          )}
        </div>
        {!isCollapsed && (
          <div style={{
            display: "grid",
            gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))",
            gap: 16,
          }}>
            {g.subs.map((s) => (
              <SectionTile
                key={s.key}
                s={s}
                href={sectionHref(s)}
                onCatalogue={() => runCatalogue(tileScope(s), s.key, `${s.label} pages`, "remaining")}
                onRecatalogue={() => runCatalogue(tileScope(s), `${s.key}:all`, `${s.label} pages`, "all")}
                busyRemaining={catBusy === s.key}
                busyRecat={catBusy === `${s.key}:all`}
              />
            ))}
          </div>
        )}
      </div>
    );
  };

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between", gap: 16, flexWrap: "wrap", marginBottom: 16 }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>Sections</h1>
          <p style={{ margin: "4px 0 0", color: "#64748b", fontSize: 13 }}>
            Catalogue each section with the <strong>no-LLM heuristic extractor</strong> and review the output.
          </p>
        </div>
        {data && (
          <div style={{ display: "flex", gap: 22, alignItems: "center" }}>
            <Summary n={data.totals.catalogued} label="catalogued" />
            <Summary n={data.totals.pages} label="pages" />
            <Summary n={data.totals.sections} label="sections" />
            <Space>
              <Button
                type="primary"
                icon={<ThunderboltOutlined />}
                disabled={totalRemaining === 0}
                loading={catBusy === "__all__"}
                onClick={() => runCatalogue(null, "__all__", `pages across ${region.toUpperCase()}`, "remaining")}
              >
                {totalRemaining === 0
                  ? "Everything catalogued"
                  : `Catalogue everything remaining (${totalRemaining})`}
              </Button>
              <Tooltip title="Re-run the extractor on every page in this region, including ones already catalogued or approved.">
                <Button
                  icon={<ReloadOutlined />}
                  disabled={data.totals.pages === 0}
                  loading={catBusy === "__all_recat__"}
                  onClick={() => runCatalogue(null, "__all_recat__", `pages across ${region.toUpperCase()}`, "all")}
                >
                  Re-catalogue all
                </Button>
              </Tooltip>
            </Space>
          </div>
        )}
      </div>

      <Alert
        type="info" showIcon style={{ marginBottom: 18 }}
        message="Deterministic engine"
        description="These runs reuse the same DOM component-gathering as the LLM pipeline but derive every card field with heuristics — no model call. Status here reflects deterministic runs only; the LLM workspace tracks its own."
      />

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
        <Segmented
          value={view}
          onChange={(v) => setView(v as "grouped" | "flat")}
          options={[
            { label: "By section", value: "grouped" },
            { label: "Flat", value: "flat" },
          ]}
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
      ) : view === "flat" ? (
        <div style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))",
          gap: 16,
          opacity: loading ? 0.6 : 1,
        }}>
          {sections.map((s) => (
            <SectionTile
              key={s.key}
              s={s}
              href={sectionHref(s)}
              onCatalogue={() => runCatalogue(tileScope(s), s.key, `${s.label} pages`, "remaining")}
              onRecatalogue={() => runCatalogue(tileScope(s), `${s.key}:all`, `${s.label} pages`, "all")}
              busyRemaining={catBusy === s.key}
              busyRecat={catBusy === `${s.key}:all`}
            />
          ))}
        </div>
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 22, opacity: loading ? 0.6 : 1 }}>
          {bigGroups.map(renderGroup)}

          {smallGroups.length > 0 && (
            <div>
              <div
                onClick={() => setOtherOpen((o) => !o)}
                style={{
                  display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap", cursor: "pointer",
                  padding: "10px 14px", background: "#f8fafc", border: "1px dashed #cbd5e1",
                  borderRadius: 12, marginBottom: otherOpen ? 12 : 0,
                }}
              >
                {otherOpen ? <DownOutlined /> : <RightOutlined />}
                <span style={{ fontSize: 16, fontWeight: 800, color: "#475569" }}>Other</span>
                <span style={{ fontSize: 12, color: "#94a3b8" }}>
                  {smallGroups.length} small section{smallGroups.length === 1 ? "" : "s"} (&lt;{SMALL_SECTION_MAX} pages each) · {smallGroupsPages} page{smallGroupsPages === 1 ? "" : "s"}
                </span>
              </div>
              {otherOpen && (
                <div style={{ display: "flex", flexDirection: "column", gap: 22 }}>
                  {smallGroups.map(renderGroup)}
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export default function DeterministicWorkspaceDashboard() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <DeterministicWorkspaceDashboardInner />
    </Suspense>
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
