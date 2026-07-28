"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Alert, Button, Card, Checkbox, Col, ConfigProvider, Drawer, Empty, Input, InputNumber,
  Modal, Row, Segmented, Space, Spin, Table, Tag, Tooltip, Typography, message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ArrowLeftOutlined, ExportOutlined, HighlightOutlined, LinkOutlined,
  PlayCircleOutlined, ReloadOutlined, RightOutlined, DownOutlined, ThunderboltOutlined,
  SearchOutlined, CloudUploadOutlined, WarningOutlined, RedoOutlined,
} from "@ant-design/icons";
import Link from "next/link";
import axios from "axios";
import { StatusFunnel, groupCounts, type SectionCard } from "@/app/content/workspace/shared";

const { Text } = Typography;
const { TextArea } = Input;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

type Region = "us" | "uk" | "ca" | "au" | "all";
type GroupBy = "vertical" | "subfolder";

// The dashboard reuses workspace SectionCard, plus a subfolder tag when the
// sections are grouped by URL subfolder instead of vertical · page-type.
type MSection = SectionCard & { subfolder?: string | null };

type SectionsResponse = {
  region: string;
  engine: string;
  group_by?: GroupBy;
  totals: { sections: number; pages: number; goldens: number; catalogued: number };
  sections: MSection[];
};

// One page row inside a section drill-in (GET /sections/detail).
type DetailPage = {
  page_id: number | string;
  url: string;
  vertical: string | null;
  page_type: string | null;
  primary_category: string | null;
  status: "catalogued" | "failed" | "untried";
  error?: string | null;   // failure reason (failed rows only), inline from /sections/detail
  run_id: number | null;
  latest_run_id: number | null;
};

type MentionRow = {
  id?: number;
  kind: "brand" | "product";
  brand_name: string | null;
  product_name: string | null;
  item_id: string | null;
  surface_text: string | null;
  seg_idx: number | null;
  char_start: number | null;
  snippet: string | null;
  block_type: string | null;
  container_type: string | null;
  container_title: string | null;
  heading_context: string | null;
  link_url: string | null;
  link_type: string | null;
  match_method: "lexicon" | "link" | "llm";
  confidence: string | null;
};

type BrandAgg = {
  brand_name: string;
  mentions: number;
  products: string[];
  methods: string[];
  linked: number;
};

type RunSummary = {
  id: number;
  url: string;
  status: string;
  source: string | null;
  created_at: string | null;
  duration_ms: number | null;
  mention_count: number;
  mentions_found: number | null;
  segments_out: number | null;
  error?: string | null;
};

type RunDetail = RunSummary & {
  debug?: Record<string, unknown>;
  mentions: MentionRow[];
  brands: BrandAgg[];
};

type QueueItem = { url: string; state: "pending" | "running" | "done" | "failed" | "skipped"; note?: string };

type BatchItem = {
  url: string;
  state: "pending" | "running" | "done" | "failed" | "skipped";
  run_id: number | null;
  mention_count: number | null;
  error: string | null;
  secs: number | null;
  skip_reason?: string | null;  // "redirected" | "dead" (self-heal skip)
};

type BatchProgress = {
  id: string;
  status: "running" | "complete";
  total: number;
  done: number;
  ok: number;
  fail: number;
  skipped?: number;          // redirect/dead URLs self-healed mid-run
  skipped_complete: number;  // URLs skipped because already catalogued
  concurrency: number;
  items: BatchItem[];
};

type BatchInfo = {
  total: number;
  done: number;
  ok: number;
  fail: number;
  skipped: number;   // already-catalogued (skipped_complete)
  healed: number;    // redirect/dead URLs self-healed this run
  status: "running" | "complete";
};

// Survives a page refresh so the progress tracker can resume polling on mount.
const ACTIVE_BATCH_KEY = "mentions_active_batch";

// ─── helpers ──────────────────────────────────────────────────────────────────

const METHOD_COLOR: Record<string, string> = { lexicon: "green", link: "blue", llm: "purple" };
const METHOD_DOT: Record<string, string> = { lexicon: "#16a34a", link: "#2563eb", llm: "#9333ea" };
const CONTAINER_COLOR: Record<string, string> = {
  body: "default", card: "gold", faq: "cyan", methodology: "geekblue", table: "magenta",
  ask_the_expert: "orange", article_section: "default", accordion: "volcano",
};

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function shortUrl(url: string): string {
  try {
    const u = new URL(url);
    return u.pathname.length > 1 ? u.pathname : u.hostname;
  } catch {
    return url;
  }
}

function mentionKey(r: MentionRow): string {
  return String(r.id ?? `${r.seg_idx}-${r.char_start}-${r.surface_text}`);
}

// Coverage = fraction of a section's pages that have a complete mentions run.
function coverageOf(s: SectionCard): number {
  const g = groupCounts(s.status_counts);
  return s.total_pages ? g.catalogued / s.total_pages : 0;
}

// ─── coverage ring ──────────────────────────────────────────────────────────────
function CoverageRing({ pct }: { pct: number }) {
  const size = 50, stroke = 5, r = (size - stroke) / 2, c = 2 * Math.PI * r;
  const done = pct >= 1;
  const col = done ? "#15803d" : pct > 0 ? "#ea580c" : "#cbd5e1";
  return (
    <div style={{ position: "relative", width: size, height: size, flexShrink: 0 }}>
      <svg width={size} height={size}>
        <circle cx={size / 2} cy={size / 2} r={r} fill="none" stroke="#f1eae4" strokeWidth={stroke} />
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
        <span style={{ fontSize: 12.5, fontWeight: 800, color: "#1e293b" }}>{Math.round(pct * 100)}</span>
        <span style={{ fontSize: 9, color: "#94a3b8" }}>%</span>
      </div>
    </div>
  );
}

// ─── section tile ─────────────────────────────────────────────────────────────
function SectionTile({
  s, onCatalogue, onRecatalogue, onOpen, busyRemaining, busyRecat,
}: {
  s: SectionCard;
  onCatalogue: () => void;
  onRecatalogue: () => void;
  onOpen: () => void;
  busyRemaining: boolean;
  busyRecat: boolean;
}) {
  const pct = coverageOf(s);
  const g = groupCounts(s.status_counts);
  const remaining = g.todo;
  const catalogued = g.catalogued;
  return (
    <div
      className="cx-card"
      style={{ padding: 16, display: "flex", flexDirection: "column", gap: 12, borderRadius: 14 }}
    >
      <div style={{ display: "flex", alignItems: "center", gap: 12, cursor: "pointer" }} onClick={onOpen}>
        <CoverageRing pct={pct} />
        <div style={{ minWidth: 0, flex: 1 }}>
          <div style={{ fontSize: 14.5, fontWeight: 700, color: "#1e1b16", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
            {s.label}
          </div>
          <div style={{ fontSize: 12, color: "#94a3b8", marginTop: 2 }}>
            {s.total_pages} page{s.total_pages === 1 ? "" : "s"} · {catalogued} catalogued
          </div>
        </div>
      </div>
      <StatusFunnel counts={s.status_counts} total={s.total_pages} compact />
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
        <Button
          size="small"
          icon={<ThunderboltOutlined />}
          disabled={remaining === 0}
          loading={busyRemaining}
          onClick={onCatalogue}
        >
          {remaining === 0 ? "All catalogued" : `Catalogue remaining (${remaining})`}
        </Button>
        <Tooltip title="Re-run the mentions pipeline on every page in this sub-section, including ones already catalogued.">
          <Button
            size="small"
            type="text"
            icon={<ReloadOutlined />}
            disabled={s.total_pages === 0}
            loading={busyRecat}
            onClick={onRecatalogue}
          >
            Re-catalogue all
          </Button>
        </Tooltip>
      </div>
    </div>
  );
}

// ─── page ─────────────────────────────────────────────────────────────────────

export default function MentionsPage() {
  const [msg, msgContextHolder] = message.useMessage();
  const [modal, modalContextHolder] = Modal.useModal();

  // ── dashboard state ──
  const [region, setRegion] = useState<Region>("us");
  const [groupBy, setGroupBy] = useState<GroupBy>("vertical");
  const [sections, setSections] = useState<SectionsResponse | null>(null);
  const [sectionsLoading, setSectionsLoading] = useState(false);
  const [q, setQ] = useState("");
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
  const [catBusy, setCatBusy] = useState<string | null>(null);

  // ── section drill-in (click a card) ──
  const [openSec, setOpenSec] = useState<MSection | null>(null);
  const [secPages, setSecPages] = useState<DetailPage[]>([]);
  const [secPagesLoading, setSecPagesLoading] = useState(false);

  // ── region-wide "issues" drawer (failed / untried across the whole region) ──
  const [issueStatus, setIssueStatus] = useState<"failed" | "untried" | null>(null);
  const [issuePages, setIssuePages] = useState<DetailPage[]>([]);
  const [issueLoading, setIssueLoading] = useState(false);
  const [rerunKey, setRerunKey] = useState<string | null>(null);

  // ── ad-hoc paste drawer + batch state ──
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [urlText, setUrlText] = useState("");
  const [useLlm, setUseLlm] = useState(true);
  const [forceLive, setForceLive] = useState(false);
  const [concurrency, setConcurrency] = useState(8);
  const [skipComplete, setSkipComplete] = useState(true);
  const [queue, setQueue] = useState<QueueItem[]>([]);
  const [running, setRunning] = useState(false);
  const [batchInfo, setBatchInfo] = useState<BatchInfo | null>(null);

  // ── run detail viewer ──
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [runsLoading, setRunsLoading] = useState(false);
  const [detail, setDetail] = useState<RunDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [view, setView] = useState<"overview" | "all">("overview");
  const [selectedBrand, setSelectedBrand] = useState<string | null>(null);

  // ── loaders ──
  const loadSections = useCallback(async (rg: Region) => {
    setSectionsLoading(true);
    try {
      const r = await axios.get(`${API_BASE}/mentions-api/sections`, { params: { region: rg, group_by: groupBy } });
      setSections(r.data);
    } catch {
      setSections(null);
    } finally {
      setSectionsLoading(false);
    }
  }, [groupBy]);

  useEffect(() => { loadSections(region); }, [region, loadSections]);

  const loadRuns = useCallback(async () => {
    setRunsLoading(true);
    try {
      const res = await axios.get(`${API_BASE}/mentions-api/runs`, { params: { limit: 50 } });
      setRuns(res.data.runs || []);
    } catch {
      msg.error("Failed to load recent runs");
    } finally {
      setRunsLoading(false);
    }
  }, [msg]);

  useEffect(() => { loadRuns(); }, [loadRuns]);

  const showDetail = useCallback((d: RunDetail) => {
    setDetail(d);
    setSelectedBrand(null);
    setView("overview");
  }, []);

  const loadDetail = useCallback(
    async (runId: number) => {
      setDetailLoading(true);
      try {
        const res = await axios.get(`${API_BASE}/mentions-api/runs/${runId}`);
        showDetail(res.data);
      } catch {
        msg.error(`Failed to load run ${runId}`);
      } finally {
        setDetailLoading(false);
      }
    },
    [showDetail, msg],
  );

  // Open a section card → load its per-page rows (status + latest run) so the
  // user can drill in, click through to a page's mentions, or see why it failed.
  const openSection = useCallback(
    async (s: MSection) => {
      setOpenSec(s);
      setSecPages([]);
      setSecPagesLoading(true);
      try {
        const params: Record<string, unknown> = { region };
        if (s.subfolder !== undefined && s.subfolder !== null) {
          params.subfolder = s.subfolder;
        } else {
          params.vertical = s.vertical || "";
          params.page_type = s.page_type || "";
        }
        const r = await axios.get(`${API_BASE}/mentions-api/sections/detail`, { params });
        setSecPages(r.data.pages || []);
      } catch {
        msg.error("Failed to load section pages");
      } finally {
        setSecPagesLoading(false);
      }
    },
    [region, msg],
  );

  // Open the region-wide issues drawer for one coverage status (failed / untried)
  // and load every matching URL across the whole region in one shot — no need to
  // click into each section card.
  const openIssues = useCallback(
    async (status: "failed" | "untried") => {
      setIssueStatus(status);
      setIssuePages([]);
      setIssueLoading(true);
      try {
        const r = await axios.get(`${API_BASE}/mentions-api/sections/detail`, {
          params: { region, status },
        });
        setIssuePages(r.data.pages || []);
      } catch {
        msg.error("Failed to load pages");
      } finally {
        setIssueLoading(false);
      }
    },
    [region, msg],
  );

  // Map a batch progress payload → the drawer queue rows + the top summary banner.
  const applyBatch = useCallback((d: BatchProgress) => {
    setQueue(
      (d.items || []).slice(0, 300).map((it) => ({
        url: it.url,
        state: it.state,
        note:
          it.state === "failed"
            ? it.error || "failed"
            : it.state === "skipped"
              ? it.error || (it.skip_reason === "dead" ? "page gone (404) — removed" : "redirected — healed")
              : it.state === "done"
                ? `${it.mention_count ?? 0} mentions${it.secs != null ? ` in ${it.secs}s` : ""}`
                : undefined,
      })),
    );
    setBatchInfo({
      total: d.total,
      done: d.done,
      ok: d.ok,
      fail: d.fail,
      skipped: d.skipped_complete,
      healed: d.skipped ?? 0,
      status: d.status,
    });
  }, []);

  // Poll a running batch until the server marks it complete. Refresh coverage
  // rings + recent runs periodically so the dashboard fills in live.
  const pollBatch = useCallback(
    async (batchId: string, opts?: { openDetail?: boolean }) => {
      setRunning(true);
      // Persist so a page refresh can resume this poll (the backend rebuilds the
      // batch from its durable manifest even after a reload wipes it in memory).
      try { localStorage.setItem(ACTIVE_BATCH_KEY, batchId); } catch { /* ignore */ }
      let openedDetail = !(opts?.openDetail);
      let ticks = 0;
      let missCount = 0;
      for (;;) {
        await sleep(2000);
        let d: BatchProgress;
        try {
          d = (await axios.get(`${API_BASE}/mentions-api/batch/${batchId}`)).data;
          missCount = 0;
        } catch (e) {
          // A 404 means the batch is truly gone (no manifest / expired). Give up
          // after a few tries so a stale localStorage id can't poll forever.
          const status = (e as { response?: { status?: number } })?.response?.status;
          if (status === 404 && ++missCount >= 3) break;
          continue; // transient — keep polling
        }
        applyBatch(d);
        if (!openedDetail) {
          const fd = (d.items || []).find((it) => it.state === "done" && it.run_id);
          if (fd?.run_id) { openedDetail = true; loadDetail(fd.run_id); }
        }
        if (++ticks % 5 === 0) loadSections(region);   // ~every 10s
        if (d.status === "complete") break;
      }
      try { localStorage.removeItem(ACTIVE_BATCH_KEY); } catch { /* ignore */ }
      setRunning(false);
      loadSections(region);
      loadRuns();
    },
    [applyBatch, loadDetail, loadSections, loadRuns, region],
  );

  // Resume a batch left running when the page was last closed/refreshed. The
  // backend rebuilds the batch from its durable manifest, so the tracker
  // reappears with real numbers (and the run continues) instead of vanishing.
  const resumedRef = useRef(false);
  useEffect(() => {
    if (resumedRef.current) return;
    resumedRef.current = true;
    let saved: string | null = null;
    try { saved = localStorage.getItem(ACTIVE_BATCH_KEY); } catch { /* ignore */ }
    if (saved) pollBatch(saved);
  }, [pollBatch]);

  // Enqueue a mentions batch for a dashboard scope (region / vertical / sub-section).
  // Mirrors the content catalogue's workspace-det "Catalogue remaining" flow: the
  // backend computes the outstanding URLs and fans them out; we just poll.
  const runCatalogue = useCallback(
    async (
      scope: { vertical?: string; page_type?: string; subfolder?: string } | null,
      busyKey: string,
      label: string,
      mode: "remaining" | "all",
      confirmed = false,
    ) => {
      const body: Record<string, unknown> = {
        region, mode, confirm: confirmed, concurrency, use_llm: useLlm,
      };
      if (scope?.vertical !== undefined) body.vertical = scope.vertical;
      if (scope?.page_type !== undefined) body.page_type = scope.page_type;
      if (scope?.subfolder !== undefined) body.subfolder = scope.subfolder;
      const verb = mode === "all" ? "Re-catalogue" : "Catalogue";
      setCatBusy(busyKey);
      try {
        const d = (await axios.post(`${API_BASE}/mentions-api/sections/catalogue-remaining`, body)).data;
        if (d.needs_confirm) {
          setCatBusy(null);
          modal.confirm({
            title: `${verb} ${d.remaining} pages?`,
            content: `Queues ${d.remaining} ${label} through the mentions pipeline (~90s each, ${concurrency} in parallel). Runs in the background — you can keep working.`,
            okText: "Queue them",
            onOk: () => runCatalogue(scope, busyKey, label, mode, true),
          });
          return;
        }
        if (!d.queued) {
          msg.info(mode === "all"
            ? "Nothing to queue — everything is already in flight."
            : "Nothing to queue — everything is already catalogued or in flight.");
          return;
        }
        msg.success(`Queued ${d.queued} page${d.queued === 1 ? "" : "s"} for ${mode === "all" ? "re-cataloguing" : "cataloguing"}.`);
        setBatchInfo(null);
        if (d.batch_id) pollBatch(d.batch_id, { openDetail: true });
      } catch {
        msg.error("Failed to queue cataloguing.");
      } finally {
        setCatBusy(null);
      }
    },
    [region, concurrency, useLlm, modal, msg, pollBatch],
  );

  // Ad-hoc paste flow (the drawer): POST /batch then poll.
  const runPasteBatch = useCallback(async () => {
    const urls = urlText.split(/\s+/).map((u) => u.trim()).filter((u) => u.startsWith("http"));
    if (!urls.length) { msg.warning("Enter at least one http(s) URL"); return; }
    setRunning(true);
    setBatchInfo(null);
    setQueue(urls.map((url) => ({ url, state: "pending" })));
    let batchId: string;
    try {
      const d0: BatchProgress = (await axios.post(`${API_BASE}/mentions-api/batch`, {
        urls, use_llm: useLlm, force_live: forceLive, concurrency, skip_complete: skipComplete,
      })).data;
      batchId = d0.id;
      applyBatch(d0);
      if (d0.skipped_complete > 0) {
        msg.info(`${d0.skipped_complete} URL(s) already complete — skipped. Running ${d0.total}.`);
      }
      if (!d0.total) { setRunning(false); return; }
    } catch (e: unknown) {
      const err = e as { response?: { data?: { detail?: string } }; message?: string };
      msg.error(err?.response?.data?.detail || err?.message || "Failed to start batch");
      setRunning(false);
      return;
    }
    pollBatch(batchId, { openDetail: true });
  }, [urlText, useLlm, forceLive, concurrency, skipComplete, applyBatch, msg, pollBatch]);

  // Re-run a single URL from the issues drawer (force a fresh fetch so a healed
  // redirect / transient 403 gets a real retry) and poll it like any other batch.
  const rerunUrl = useCallback(
    async (url: string) => {
      setRerunKey(url);
      setBatchInfo(null);
      setQueue([{ url, state: "pending" }]);
      try {
        const d0: BatchProgress = (await axios.post(`${API_BASE}/mentions-api/batch`, {
          urls: [url], use_llm: useLlm, force_live: true, concurrency: 1, skip_complete: false,
        })).data;
        applyBatch(d0);
        if (!d0.total) { msg.info("Nothing to run — URL was skipped (redirect/gone)."); return; }
        msg.success("Re-running…");
        await pollBatch(d0.id, { openDetail: true });
        // Refresh whichever drawer is open so the retried row updates in place.
        if (issueStatus) openIssues(issueStatus);
        if (openSec) openSection(openSec);
      } catch (e: unknown) {
        const err = e as { response?: { data?: { detail?: string } }; message?: string };
        msg.error(err?.response?.data?.detail || err?.message || "Failed to re-run");
      } finally {
        setRerunKey(null);
      }
    },
    [useLlm, applyBatch, msg, pollBatch, issueStatus, openIssues, openSec, openSection],
  );

  // ─── derived: sections grouped by vertical ──────────────────────────────────
  const allSections = sections?.sections || [];
  const filtered = useMemo(
    () => allSections.filter((s) => !q.trim() || s.label.toLowerCase().includes(q.trim().toLowerCase())),
    [allSections, q],
  );
  const totalRemaining = allSections.reduce((acc, s) => acc + groupCounts(s.status_counts).todo, 0);
  // Region-wide coverage tallies straight off the loaded section cards — no extra
  // fetch. Drives the toolbar "Failed / Untried" quick-filter chips.
  const failedTotal = allSections.reduce((acc, s) => acc + (s.status_counts.failed || 0), 0);
  const untriedTotal = allSections.reduce((acc, s) => acc + (s.status_counts.untried || 0), 0);

  const grouped = useMemo(() => {
    const m = new Map<string, SectionCard[]>();
    for (const s of filtered) {
      const key = s.vertical || "—";
      const arr = m.get(key);
      if (arr) arr.push(s); else m.set(key, [s]);
    }
    return Array.from(m.entries())
      .map(([vertical, subs]) => {
        const total_pages = subs.reduce((a, s) => a + s.total_pages, 0);
        const remaining = subs.reduce((a, s) => a + groupCounts(s.status_counts).todo, 0);
        const catalogued = subs.reduce((a, s) => a + groupCounts(s.status_counts).catalogued, 0);
        return { vertical, subs, total_pages, remaining, catalogued };
      })
      .sort((a, b) => b.remaining - a.remaining || b.total_pages - a.total_pages || a.vertical.localeCompare(b.vertical));
  }, [filtered]);

  const toggleCollapse = (vertical: string) =>
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(vertical)) next.delete(vertical); else next.add(vertical);
      return next;
    });

  // ─── derived data for the drill-down ────────────────────────────────────────
  const brandMentions = useMemo<MentionRow[]>(() => {
    if (!detail || !selectedBrand) return [];
    return (detail.mentions || []).filter((m) => (m.brand_name || "(unknown)") === selectedBrand);
  }, [detail, selectedBrand]);

  const brandProductCounts = useMemo<{ name: string; count: number }[]>(() => {
    const counts = new Map<string, number>();
    for (const m of brandMentions) {
      if (m.kind === "product" && m.product_name) {
        counts.set(m.product_name, (counts.get(m.product_name) || 0) + 1);
      }
    }
    return Array.from(counts, ([name, count]) => ({ name, count })).sort((a, b) => b.count - a.count);
  }, [brandMentions]);

  const brandLinks = useMemo(() => brandMentions.filter((m) => m.link_url), [brandMentions]);

  // ─── tables ─────────────────────────────────────────────────────────────────
  const runColumns: ColumnsType<RunSummary> = useMemo(
    () => [
      { title: "#", dataIndex: "id", width: 60 },
      {
        title: "URL",
        dataIndex: "url",
        ellipsis: true,
        render: (url: string) => (
          <Tooltip title={url}>
            <Text style={{ fontSize: 12 }}>{shortUrl(url)}</Text>
          </Tooltip>
        ),
      },
      {
        title: "Status",
        dataIndex: "status",
        width: 90,
        render: (s: string) => <Tag color={s === "complete" ? "green" : "red"}>{s}</Tag>,
      },
      { title: "Mentions", dataIndex: "mention_count", width: 90, align: "right" as const },
      {
        title: "Time",
        dataIndex: "duration_ms",
        width: 80,
        align: "right" as const,
        render: (ms: number | null) => (ms != null ? `${(ms / 1000).toFixed(1)}s` : "–"),
      },
    ],
    [],
  );

  const brandColumns: ColumnsType<BrandAgg> = useMemo(
    () => [
      {
        title: "Brand",
        dataIndex: "brand_name",
        sorter: (a: BrandAgg, b: BrandAgg) => a.brand_name.localeCompare(b.brand_name),
        render: (v: string) => <Text strong>{v}</Text>,
      },
      {
        title: "Mentions",
        dataIndex: "mentions",
        width: 92,
        align: "right" as const,
        defaultSortOrder: "descend" as const,
        sorter: (a: BrandAgg, b: BrandAgg) => a.mentions - b.mentions,
        render: (n: number) => <Text strong>{n}</Text>,
      },
      {
        title: "Products mentioned",
        dataIndex: "products",
        render: (products: string[]) =>
          products.length ? (
            <Space wrap size={[4, 4]}>
              {products.slice(0, 3).map((p) => (
                <Tag key={p} style={{ marginInlineEnd: 0, fontSize: 11.5 }}>{p}</Tag>
              ))}
              {products.length > 3 && (
                <Tooltip title={products.slice(3).join(", ")}>
                  <Tag style={{ marginInlineEnd: 0, fontSize: 11.5 }}>+{products.length - 3}</Tag>
                </Tooltip>
              )}
            </Space>
          ) : (
            <Text type="secondary" style={{ fontSize: 12 }}>brand only</Text>
          ),
      },
      {
        title: "Linked",
        dataIndex: "linked",
        width: 84,
        align: "right" as const,
        sorter: (a: BrandAgg, b: BrandAgg) => a.linked - b.linked,
        render: (n: number, r: BrandAgg) =>
          n > 0 ? (
            <Text style={{ fontSize: 12.5, color: "#475569" }}>
              <LinkOutlined style={{ marginRight: 4, color: "#94a3b8" }} />
              {n}/{r.mentions}
            </Text>
          ) : (
            <Text type="secondary">–</Text>
          ),
      },
      {
        title: "Found via",
        dataIndex: "methods",
        width: 150,
        render: (methods: string[]) => (
          <Space size={10}>
            {methods.map((m) => (
              <span key={m} style={{ fontSize: 12, color: "#475569", display: "inline-flex", alignItems: "center", gap: 5 }}>
                <span style={{ width: 7, height: 7, borderRadius: 999, background: METHOD_DOT[m] || "#94a3b8", display: "inline-block" }} />
                {m}
              </span>
            ))}
          </Space>
        ),
      },
      { title: "", width: 36, render: () => <RightOutlined style={{ color: "#cbd5e1", fontSize: 11 }} /> },
    ],
    [],
  );

  const mentionColumns: ColumnsType<MentionRow> = useMemo(
    () => [
      {
        title: "Brand",
        dataIndex: "brand_name",
        width: 170,
        sorter: (a: MentionRow, b: MentionRow) =>
          (a.brand_name || "").localeCompare(b.brand_name || ""),
        render: (v: string | null) => v || <Text type="secondary">?</Text>,
      },
      {
        title: "Product",
        dataIndex: "product_name",
        width: 210,
        ellipsis: true,
        render: (v: string | null, r: MentionRow) =>
          r.kind === "product" && v ? v : <Text type="secondary">–</Text>,
      },
      {
        title: "Surface text",
        dataIndex: "surface_text",
        ellipsis: true,
        render: (v: string | null, r: MentionRow) => (
          <Tooltip title={r.snippet || undefined} styles={{ root: { maxWidth: 520 } }}>
            <Text code style={{ fontSize: 12 }}>{v}</Text>
          </Tooltip>
        ),
      },
      {
        title: "Where",
        width: 125,
        filters: Object.keys(CONTAINER_COLOR).map((c) => ({ text: c, value: c })),
        onFilter: (v, r) => r.container_type === v,
        render: (_: unknown, r: MentionRow) => (
          <Tooltip title={r.container_title || undefined}>
            <Tag color={CONTAINER_COLOR[r.container_type || "body"] || "default"}>
              {r.container_type || "body"}
            </Tag>
          </Tooltip>
        ),
      },
      {
        title: "Section",
        dataIndex: "heading_context",
        width: 190,
        ellipsis: true,
        render: (v: string | null) => <Text type="secondary" style={{ fontSize: 12 }}>{v}</Text>,
      },
      {
        title: "Method",
        dataIndex: "match_method",
        width: 95,
        filters: ["lexicon", "link", "llm"].map((m) => ({ text: m, value: m })),
        onFilter: (v, r) => r.match_method === v,
        render: (m: string) => <Tag color={METHOD_COLOR[m] || "default"}>{m}</Tag>,
      },
      {
        title: "Conf",
        dataIndex: "confidence",
        width: 78,
        render: (c: string | null) =>
          c ? <Tag color={c === "high" ? "green" : c === "medium" ? "orange" : "red"}>{c}</Tag> : null,
      },
      {
        title: "Link",
        width: 56,
        align: "center" as const,
        render: (_: unknown, r: MentionRow) =>
          r.link_url ? (
            <Tooltip title={`${r.link_type}: ${r.link_url}`}>
              <a
                href={r.link_url.startsWith("http") ? r.link_url : undefined}
                target="_blank"
                rel="noreferrer"
              >
                {r.link_type === "external" ? <ExportOutlined /> : <LinkOutlined />}
              </a>
            </Tooltip>
          ) : null,
      },
    ],
    [],
  );

  const brandMentionColumns = useMemo(
    () => mentionColumns.filter((c) => c.title !== "Brand"),
    [mentionColumns],
  );

  const debug = (detail?.debug || {}) as Record<string, unknown>;

  // ─── batch progress banner ──────────────────────────────────────────────────
  const batchBanner = batchInfo && (running || batchInfo.status === "running" || batchInfo.done < batchInfo.total) ? (
    <Alert
      type={batchInfo.status === "complete" ? "success" : "info"}
      showIcon
      style={{ marginBottom: 16 }}
      message={
        <Space size={14} wrap>
          <Text strong>{batchInfo.done}/{batchInfo.total} pages</Text>
          <Text style={{ color: "#16a34a" }}>ok {batchInfo.ok}</Text>
          <Text style={{ color: batchInfo.fail ? "#dc2626" : "#94a3b8" }}>fail {batchInfo.fail}</Text>
          {batchInfo.healed > 0 && (
            <Text style={{ color: "#d97706" }} title="URLs that now redirect or are gone — self-healed in the inventory, not catalogued">
              redirect/gone {batchInfo.healed}
            </Text>
          )}
          {batchInfo.skipped > 0 && <Text type="secondary">already done {batchInfo.skipped}</Text>}
          <Tag color={batchInfo.status === "complete" ? "green" : "blue"}>
            {batchInfo.status === "complete" ? "done" : "running"}
          </Tag>
          {batchInfo.status !== "complete" && <Text type="secondary" style={{ fontSize: 12 }}>coverage updates as pages finish</Text>}
        </Space>
      }
    />
  ) : null;

  // ─── section grid ───────────────────────────────────────────────────────────
  const renderGroup = (g: { vertical: string; subs: SectionCard[]; total_pages: number; remaining: number; catalogued: number }) => {
    const realVertical = g.vertical !== "—";
    const isCollapsed = collapsed.has(g.vertical);
    return (
      <div key={g.vertical}>
        <div style={{
          display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap",
          padding: "10px 14px", background: "#fff7f2", border: "1px solid #fde3d3",
          borderRadius: 12, marginBottom: 12,
        }}>
          <span
            onClick={() => toggleCollapse(g.vertical)}
            style={{ cursor: "pointer", display: "inline-flex", alignItems: "center", gap: 8 }}
          >
            {isCollapsed ? <RightOutlined /> : <DownOutlined />}
            <span style={{ fontSize: 16, fontWeight: 800, color: "#1e1b16" }}>{g.vertical}</span>
          </span>
          <span style={{ fontSize: 12, color: "#94a3b8" }}>
            {g.subs.length} sub-section{g.subs.length === 1 ? "" : "s"} · {g.total_pages} page{g.total_pages === 1 ? "" : "s"} · {g.catalogued} catalogued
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
            </Space>
          )}
        </div>
        {!isCollapsed && (
          <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))", gap: 14 }}>
            {g.subs.map((s) => (
              <SectionTile
                key={s.key}
                s={s}
                onCatalogue={() => runCatalogue({ vertical: s.vertical || "", page_type: s.page_type || "" }, s.key, `${s.label} pages`, "remaining")}
                onRecatalogue={() => runCatalogue({ vertical: s.vertical || "", page_type: s.page_type || "" }, `${s.key}:all`, `${s.label} pages`, "all")}
                onOpen={() => openSection(s as MSection)}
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
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
    {msgContextHolder}
    {modalContextHolder}
    <div className="cx-scope cx-ember cx-row-zebra" style={{ maxWidth: 1500, margin: "0 auto", padding: "28px 24px 48px" }}>
      <div className="cx-hero" style={{ padding: "20px 24px", marginBottom: 18 }}>
        <span className="cx-eyebrow">Mentions</span>
        <h1 style={{ margin: "10px 0 2px", fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.2 }}>
          Editorial <span className="cx-gradient-text">Mentions</span>
        </h1>
        <Text style={{ fontSize: 13, color: "#64748b" }}>
          Catalogue brand &amp; product mentions across the editorial inventory — pick a section and run the pipeline.
        </Text>
      </div>

      {/* ── dashboard toolbar ── */}
      <div style={{ display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap", marginBottom: 16 }}>
        <Segmented
          value={region}
          onChange={(v) => setRegion(v as Region)}
          options={[
            { label: "US", value: "us" }, { label: "UK", value: "uk" },
            { label: "CA", value: "ca" }, { label: "AU", value: "au" }, { label: "All", value: "all" },
          ]}
        />
        <Tooltip title="Group tiles by editorial vertical · page-type, or by URL subfolder (credit-cards, banking, health …).">
          <Segmented
            value={groupBy}
            onChange={(v) => setGroupBy(v as GroupBy)}
            options={[
              { label: "By vertical", value: "vertical" },
              { label: "By subfolder", value: "subfolder" },
            ]}
          />
        </Tooltip>
        <Input
          allowClear prefix={<SearchOutlined />} placeholder="Filter sections"
          value={q} onChange={(e) => setQ(e.target.value)} style={{ width: 240 }}
        />
        {sections && (
          <Space size={20} style={{ marginLeft: 4 }}>
            <Summary n={sections.totals.catalogued} label="catalogued" />
            <Summary n={sections.totals.pages} label="pages" />
            <Summary n={sections.totals.sections} label="sections" />
          </Space>
        )}
        {sections && (
          <Space size={6}>
            <Tooltip title="Show every failed URL across this region in one list">
              <Button
                size="small"
                danger={failedTotal > 0}
                disabled={failedTotal === 0}
                icon={<WarningOutlined />}
                onClick={() => openIssues("failed")}
              >
                Failed ({failedTotal})
              </Button>
            </Tooltip>
            <Tooltip title="Show every not-yet-catalogued URL across this region">
              <Button
                size="small"
                disabled={untriedTotal === 0}
                onClick={() => openIssues("untried")}
              >
                Untried ({untriedTotal})
              </Button>
            </Tooltip>
          </Space>
        )}
        <Space style={{ marginLeft: "auto" }}>
          <Button icon={<CloudUploadOutlined />} onClick={() => setDrawerOpen(true)}>
            Paste URLs
          </Button>
          <Button icon={<ReloadOutlined />} onClick={() => loadSections(region)} loading={sectionsLoading} />
          <Button
            type="primary" className="cx-btn-gradient" icon={<ThunderboltOutlined />}
            disabled={totalRemaining === 0}
            loading={catBusy === "__all__"}
            onClick={() => runCatalogue(null, "__all__", `pages across ${region.toUpperCase()}`, "remaining")}
          >
            {totalRemaining === 0 ? "Everything catalogued" : `Catalogue everything remaining (${totalRemaining})`}
          </Button>
        </Space>
      </div>

      {batchBanner}

      {/* ── section grid ── */}
      {sectionsLoading && !sections ? (
        <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>
      ) : filtered.length === 0 ? (
        <Card className="cx-card"><Empty description="No sections in this region" /></Card>
      ) : groupBy === "subfolder" ? (
        <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(320px, 1fr))", gap: 14, opacity: sectionsLoading ? 0.6 : 1 }}>
          {filtered.map((s) => (
            <SectionTile
              key={s.key}
              s={s}
              onCatalogue={() => runCatalogue({ subfolder: s.subfolder || "" }, s.key, `${s.label} pages`, "remaining")}
              onRecatalogue={() => runCatalogue({ subfolder: s.subfolder || "" }, `${s.key}:all`, `${s.label} pages`, "all")}
              onOpen={() => openSection(s)}
              busyRemaining={catBusy === s.key}
              busyRecat={catBusy === `${s.key}:all`}
            />
          ))}
        </div>
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 22, opacity: sectionsLoading ? 0.6 : 1 }}>
          {grouped.map(renderGroup)}
        </div>
      )}

      {/* ── recent runs + run detail ── */}
      <Row gutter={16} style={{ marginTop: 26 }}>
        <Col xs={24} lg={8}>
          <Card
            size="small"
            className="cx-card"
            title="Recent runs"
            extra={<Button size="small" icon={<ReloadOutlined />} onClick={loadRuns} loading={runsLoading} />}
          >
            {runsLoading && <div className="cx-loading" style={{ marginBottom: 8 }} />}
            <Table<RunSummary>
              rowKey="id"
              size="small"
              columns={runColumns}
              dataSource={runs}
              pagination={{ pageSize: 10, size: "small" }}
              onRow={(r: RunSummary) => ({ onClick: () => loadDetail(r.id), style: { cursor: "pointer" } })}
              rowClassName={(r: RunSummary) => (detail && r.id === detail.id ? "ant-table-row-selected" : "")}
            />
          </Card>
        </Col>

        <Col xs={24} lg={16}>
          {detailLoading ? (
            <Card className="cx-card"><div className="cx-loading" /></Card>
          ) : !detail ? (
            <Card className="cx-card">
              <Empty description="Pick a recent run to see its mentions, or catalogue a section above" />
            </Card>
          ) : (
            <>
              <Card size="small" className="cx-card" style={{ marginBottom: 16 }}>
                <div style={{ display: "flex", justifyContent: "space-between", gap: 12, flexWrap: "wrap", alignItems: "flex-start" }}>
                  <div style={{ minWidth: 0 }}>
                    <div style={{ fontSize: 11.5, color: "#94a3b8", fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.04em", marginBottom: 2 }}>
                      Run #{detail.id}
                      <span style={{ margin: "0 6px" }}>·</span>
                      <span style={{ color: detail.status === "complete" ? "#16a34a" : "#dc2626" }}>{detail.status}</span>
                      {detail.source && (<><span style={{ margin: "0 6px" }}>·</span>{detail.source}</>)}
                      {detail.duration_ms != null && (<><span style={{ margin: "0 6px" }}>·</span>{(detail.duration_ms / 1000).toFixed(1)}s</>)}
                    </div>
                    <a href={detail.url} target="_blank" rel="noreferrer" style={{ fontSize: 15, fontWeight: 700, color: "#0f172a" }}>
                      {shortUrl(detail.url)} <ExportOutlined style={{ fontSize: 12, color: "#94a3b8" }} />
                    </a>
                  </div>
                  {detail.status === "complete" && detail.mention_count > 0 && (
                    <Link href={`/content/mentions/highlight/${detail.id}`} target="_blank">
                      <Button className="cx-btn-gradient" size="small" icon={<HighlightOutlined />}>
                        Highlight on page
                      </Button>
                    </Link>
                  )}
                </div>
                {detail.error && <Alert type="error" showIcon message={detail.error} style={{ marginTop: 10 }} />}
                {typeof debug.llm_error === "string" && (
                  <Alert type="warning" showIcon message={`LLM detection failed: ${debug.llm_error}`} style={{ marginTop: 10 }} />
                )}
                <div style={{ display: "flex", gap: 0, marginTop: 12, flexWrap: "wrap", alignItems: "baseline" }}>
                  {[
                    { v: detail.brands?.length ?? 0, l: "brands" },
                    { v: detail.mention_count, l: "mentions" },
                    { v: (debug.links_external as number) ?? 0, l: "ext. links" },
                  ].map((s, i) => (
                    <React.Fragment key={s.l}>
                      {i > 0 && <span style={{ margin: "0 12px", color: "#e2e8f0" }}>|</span>}
                      <span style={{ whiteSpace: "nowrap" }}>
                        <Text strong style={{ fontSize: 15 }}>{s.v}</Text>
                        <Text type="secondary" style={{ fontSize: 12, marginLeft: 5 }}>{s.l}</Text>
                      </span>
                    </React.Fragment>
                  ))}
                </div>
              </Card>

              {selectedBrand ? (
                <Card
                  size="small"
                  className="cx-card"
                  title={
                    <Space>
                      <Button size="small" icon={<ArrowLeftOutlined />} onClick={() => setSelectedBrand(null)}>
                        Brands
                      </Button>
                      <Text strong style={{ fontSize: 15 }}>{selectedBrand}</Text>
                      <Text type="secondary" style={{ fontSize: 12.5, fontWeight: 400 }}>
                        {brandMentions.length} mentions{brandLinks.length > 0 && ` · ${brandLinks.length} linked`}
                      </Text>
                    </Space>
                  }
                >
                  {brandProductCounts.length > 0 && (
                    <div style={{ marginBottom: 12 }}>
                      <Text type="secondary" style={{ fontSize: 12 }}>Products: </Text>
                      <Space wrap size={[4, 4]}>
                        {brandProductCounts.map((p) => (
                          <Tag key={p.name}>{p.name} × {p.count}</Tag>
                        ))}
                      </Space>
                    </div>
                  )}
                  <Table<MentionRow>
                    rowKey={mentionKey}
                    size="small"
                    columns={brandMentionColumns}
                    dataSource={brandMentions}
                    pagination={{ pageSize: 25, size: "small" }}
                    scroll={{ x: 1000 }}
                  />
                </Card>
              ) : (
                <Card
                  size="small"
                  className="cx-card"
                  title={
                    <Segmented
                      value={view}
                      onChange={(v) => setView(v as "overview" | "all")}
                      options={[
                        { label: `Brands (${detail.brands?.length ?? 0})`, value: "overview" },
                        { label: `All mentions (${detail.mentions?.length ?? 0})`, value: "all" },
                      ]}
                    />
                  }
                >
                  {view === "overview" ? (
                    <Table<BrandAgg>
                      rowKey="brand_name"
                      size="small"
                      columns={brandColumns}
                      dataSource={detail.brands || []}
                      pagination={{ pageSize: 25, size: "small" }}
                      onRow={(r: BrandAgg) => ({
                        onClick: () => setSelectedBrand(r.brand_name),
                        style: { cursor: "pointer" },
                      })}
                    />
                  ) : (
                    <Table<MentionRow>
                      rowKey={mentionKey}
                      size="small"
                      columns={mentionColumns}
                      dataSource={detail.mentions || []}
                      pagination={{ pageSize: 50, size: "small", showSizeChanger: true }}
                      scroll={{ x: 1150 }}
                    />
                  )}
                </Card>
              )}
            </>
          )}
        </Col>
      </Row>

      {/* ── section drill-in drawer (click a card) ── */}
      <Drawer
        title={
          openSec ? (
            <Space direction="vertical" size={2}>
              <Text strong style={{ fontSize: 15 }}>{openSec.label}</Text>
              <Text type="secondary" style={{ fontSize: 12 }}>
                {openSec.total_pages} page{openSec.total_pages === 1 ? "" : "s"} in this section
              </Text>
            </Space>
          ) : "Section"
        }
        placement="right"
        width={780}
        open={!!openSec}
        onClose={() => setOpenSec(null)}
        extra={
          openSec && (
            <Button
              size="small"
              type="primary"
              icon={<ThunderboltOutlined />}
              loading={catBusy === openSec.key}
              disabled={groupCounts(openSec.status_counts).todo === 0}
              onClick={() => {
                const sc = openSec;
                const scope = sc.subfolder !== undefined && sc.subfolder !== null
                  ? { subfolder: sc.subfolder || "" }
                  : { vertical: sc.vertical || "", page_type: sc.page_type || "" };
                runCatalogue(scope, sc.key, `${sc.label} pages`, "remaining");
              }}
            >
              {groupCounts(openSec.status_counts).todo === 0
                ? "All catalogued"
                : `Catalogue remaining (${groupCounts(openSec.status_counts).todo})`}
            </Button>
          )
        }
      >
        {secPagesLoading ? (
          <div style={{ textAlign: "center", padding: 60 }}><Spin /></div>
        ) : (
          <Table<DetailPage>
            rowKey="page_id"
            size="small"
            pagination={{ pageSize: 25, size: "small" }}
            dataSource={secPages}
            expandable={{
              rowExpandable: (r: DetailPage) => r.status === "failed" && !!r.error,
              expandedRowRender: (r: DetailPage) => (
                <div
                  style={{
                    fontFamily: "monospace", fontSize: 11.5, whiteSpace: "pre-wrap",
                    wordBreak: "break-word", color: "#9f1239", background: "#fff1f2",
                    border: "1px solid #fecdd3", borderRadius: 6, padding: "8px 10px",
                  }}
                >
                  {r.error || "No error message recorded."}
                </div>
              ),
            }}
            columns={[
              {
                title: "Page",
                dataIndex: "url",
                width: 200,
                ellipsis: true,
                render: (url: string) => (
                  <Tooltip title={url}>
                    <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
                      {shortUrl(url)}
                    </a>
                  </Tooltip>
                ),
              },
              {
                title: "Status",
                dataIndex: "status",
                width: 96,
                filters: [
                  { text: "catalogued", value: "catalogued" },
                  { text: "failed", value: "failed" },
                  { text: "untried", value: "untried" },
                ],
                onFilter: (v, r) => r.status === v,
                render: (s: DetailPage["status"]) => (
                  <Tag color={s === "catalogued" ? "green" : s === "failed" ? "red" : "default"}>{s}</Tag>
                ),
              },
              {
                // Error text sits inline so filtering to "failed" shows every
                // reason at once; expand the row for the full message.
                title: "Error",
                dataIndex: "error",
                ellipsis: true,
                render: (error: string | null, r: DetailPage) =>
                  r.status === "failed" ? (
                    error ? (
                      <Tooltip title={error}>
                        <Text style={{ fontSize: 11.5, color: "#9f1239" }}>{error}</Text>
                      </Tooltip>
                    ) : (
                      <Text type="secondary" style={{ fontSize: 11.5 }}>no message</Text>
                    )
                  ) : (
                    <Text type="secondary" style={{ fontSize: 11.5 }}>—</Text>
                  ),
              },
              {
                title: "",
                width: 120,
                align: "right" as const,
                render: (_: unknown, r: DetailPage) => {
                  if (r.status === "failed") {
                    return (
                      <Button
                        size="small"
                        icon={<RedoOutlined />}
                        loading={rerunKey === r.url}
                        disabled={!!rerunKey && rerunKey !== r.url}
                        onClick={() => rerunUrl(r.url)}
                      >
                        Retry
                      </Button>
                    );
                  }
                  const rid = r.run_id ?? r.latest_run_id;
                  if (!rid) return <Text type="secondary" style={{ fontSize: 12 }}>not run yet</Text>;
                  return (
                    <Space size={4}>
                      <Button
                        size="small"
                        type="link"
                        onClick={() => { loadDetail(rid); setOpenSec(null); }}
                      >
                        View mentions
                      </Button>
                      {r.status === "catalogued" && r.run_id && (
                        <Link href={`/content/mentions/highlight/${r.run_id}`} target="_blank">
                          <Tooltip title="Highlight on page"><HighlightOutlined style={{ color: "#94a3b8" }} /></Tooltip>
                        </Link>
                      )}
                    </Space>
                  );
                },
              },
            ]}
          />
        )}
      </Drawer>

      {/* ── region-wide issues drawer (Failed / Untried quick-filter) ── */}
      <Drawer
        title={
          <Space direction="vertical" size={2}>
            <Text strong style={{ fontSize: 15 }}>
              {issueStatus === "failed" ? "Failed URLs" : "Untried URLs"} · {region.toUpperCase()}
            </Text>
            <Text type="secondary" style={{ fontSize: 12 }}>
              {issuePages.length} page{issuePages.length === 1 ? "" : "s"} across the whole region
            </Text>
          </Space>
        }
        placement="right"
        width={680}
        open={!!issueStatus}
        onClose={() => setIssueStatus(null)}
        extra={
          issueStatus && issuePages.length > 0 && (
            <Button
              size="small"
              type="primary"
              icon={<ThunderboltOutlined />}
              loading={running}
              onClick={() => runCatalogue(null, "__all__", `pages across ${region.toUpperCase()}`, "remaining")}
            >
              {issueStatus === "failed" ? "Retry all remaining" : "Catalogue all remaining"}
            </Button>
          )
        }
      >
        {issueStatus === "failed" && issuePages.length > 0 && (
          <Text type="secondary" style={{ fontSize: 12, display: "block", marginBottom: 8 }}>
            Error reasons show inline below — expand a row for the full message. No need to leave this list.
          </Text>
        )}
        {issueLoading ? (
          <div style={{ textAlign: "center", padding: 60 }}><Spin /></div>
        ) : issuePages.length === 0 ? (
          <Empty description={`No ${issueStatus} pages in ${region.toUpperCase()}`} />
        ) : (
          <Table<DetailPage>
            rowKey="page_id"
            size="small"
            pagination={{ pageSize: 25, size: "small" }}
            dataSource={issuePages}
            expandable={
              issueStatus === "failed"
                ? {
                    rowExpandable: (r: DetailPage) => !!r.error,
                    expandedRowRender: (r: DetailPage) => (
                      <div
                        style={{
                          fontFamily: "monospace", fontSize: 11.5, whiteSpace: "pre-wrap",
                          wordBreak: "break-word", color: "#9f1239", background: "#fff1f2",
                          border: "1px solid #fecdd3", borderRadius: 6, padding: "8px 10px",
                        }}
                      >
                        {r.error || "No error message recorded."}
                      </div>
                    ),
                  }
                : undefined
            }
            columns={[
              {
                title: "Page",
                dataIndex: "url",
                width: issueStatus === "failed" ? 220 : undefined,
                ellipsis: true,
                render: (url: string) => (
                  <Tooltip title={url}>
                    <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
                      {shortUrl(url)}
                    </a>
                  </Tooltip>
                ),
              },
              issueStatus === "failed"
                ? {
                    title: "Error",
                    dataIndex: "error",
                    ellipsis: true,
                    render: (error: string | null) =>
                      error ? (
                        <Tooltip title={error}>
                          <Text style={{ fontSize: 11.5, color: "#9f1239" }}>{error}</Text>
                        </Tooltip>
                      ) : (
                        <Text type="secondary" style={{ fontSize: 11.5 }}>no message</Text>
                      ),
                  }
                : {
                    title: "Section",
                    width: 150,
                    ellipsis: true,
                    render: (_: unknown, r: DetailPage) => (
                      <Text type="secondary" style={{ fontSize: 11.5 }}>
                        {[r.vertical, r.page_type].filter(Boolean).join(" · ") || "—"}
                      </Text>
                    ),
                  },
              {
                title: "",
                width: 96,
                align: "right" as const,
                render: (_: unknown, r: DetailPage) => (
                  <Button
                    size="small"
                    icon={<RedoOutlined />}
                    loading={rerunKey === r.url}
                    disabled={!!rerunKey && rerunKey !== r.url}
                    onClick={() => rerunUrl(r.url)}
                  >
                    {issueStatus === "failed" ? "Retry" : "Catalogue"}
                  </Button>
                ),
              },
            ]}
          />
        )}
      </Drawer>

      {/* ── ad-hoc URL paste drawer ── */}
      <Drawer
        title="Catalogue specific URLs"
        placement="right"
        width={460}
        open={drawerOpen}
        onClose={() => setDrawerOpen(false)}
      >
        <Text type="secondary" style={{ fontSize: 12.5 }}>
          For one-off runs. Most cataloguing is better done from the section grid.
        </Text>
        <TextArea
          rows={6}
          style={{ marginTop: 12 }}
          placeholder={"One URL per line, e.g.\nhttps://www.forbes.com/advisor/credit-cards/best/travel/"}
          value={urlText}
          onChange={(e) => setUrlText(e.target.value)}
          disabled={running}
        />
        <Space style={{ marginTop: 10 }} wrap>
          <Checkbox checked={useLlm} onChange={(e) => setUseLlm(e.target.checked)} disabled={running}>
            LLM sweep (pass C)
          </Checkbox>
          <Checkbox checked={forceLive} onChange={(e) => setForceLive(e.target.checked)} disabled={running}>
            Force live fetch
          </Checkbox>
          <Checkbox checked={skipComplete} onChange={(e) => setSkipComplete(e.target.checked)} disabled={running}>
            Skip already-complete
          </Checkbox>
        </Space>
        <div style={{ marginTop: 10, display: "flex", alignItems: "center", gap: 8 }}>
          <Text style={{ fontSize: 12, color: "#64748b" }}>Concurrency</Text>
          <InputNumber
            min={1} max={40} value={concurrency}
            onChange={(v) => setConcurrency(typeof v === "number" ? v : 8)}
            disabled={running} size="small" style={{ width: 72 }}
          />
          <Text type="secondary" style={{ fontSize: 11 }}>parallel pages</Text>
        </div>
        <Button
          className="cx-btn-gradient"
          icon={<PlayCircleOutlined />}
          onClick={runPasteBatch}
          loading={running}
          block
          style={{ marginTop: 14 }}
        >
          {running ? "Extracting…" : "Extract mentions"}
        </Button>
        {queue.length > 0 && (
          <div style={{ marginTop: 14 }}>
            {queue.map((it, i) => (
              <div key={i} style={{ fontSize: 12, marginBottom: 4, display: "flex", gap: 6 }}>
                <Tag
                  color={it.state === "done" ? "green" : it.state === "failed" ? "red" : it.state === "running" ? "blue" : it.state === "skipped" ? "orange" : "default"}
                  style={{ minWidth: 64, textAlign: "center" }}
                >
                  {it.state}
                </Tag>
                <Text ellipsis style={{ flex: 1 }} title={it.url}>{shortUrl(it.url)}</Text>
                {it.note && <Text type="secondary">{it.note}</Text>}
              </div>
            ))}
          </div>
        )}
      </Drawer>
    </div>
    </ConfigProvider>
  );
}

function Summary({ n, label }: { n: number; label: string }) {
  return (
    <div style={{ textAlign: "center" }}>
      <div style={{ fontSize: 20, fontWeight: 800, color: "#1e1b16" }}>{n.toLocaleString()}</div>
      <div style={{ fontSize: 10.5, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>{label}</div>
    </div>
  );
}
