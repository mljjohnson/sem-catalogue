"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import axios from "axios";
import {
  Table, Button, Space, Tag, Tooltip, Spin, Empty, App,
  Popconfirm, Typography, InputNumber, Progress, Alert, Segmented,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ThunderboltOutlined, ReloadOutlined, ExportOutlined,
  AppstoreOutlined, StopOutlined, ExperimentOutlined, ClearOutlined,
} from "@ant-design/icons";
import {
  getWBase, getCBase, getInvBase, PageRow, PageStatus, StatusChip, StatusFunnel, STATUS_META,
  STATUS_GROUPS, StatusGroupKey, statusGroupOf, groupCounts,
  urlLabel,
} from "../../workspace/shared";

const { Text } = Typography;

// ── Subfolder-stratified sampling ────────────────────────────────────────────
// Auto-sample used to take the first N untried pages in URL order, so repeated
// samples kept hitting the same corner of the site. Instead we bucket candidates
// by the URL subfolder(s) that VARY within this section (the common leading path
// prefix is stripped first) and round-robin across buckets, picking randomly
// within each. That spreads the sample across distinct content areas.
function pathSegments(url: string): string[] {
  try {
    return new URL(url).pathname.split("/").filter(Boolean);
  } catch {
    return url.split("?")[0].split("/").filter(Boolean);
  }
}

function commonPrefixLen(urls: string[]): number {
  if (urls.length === 0) return 0;
  const segLists = urls.map(pathSegments);
  const first = segLists[0];
  let i = 0;
  for (; i < first.length; i++) {
    const seg = first[i];
    if (!segLists.every((s) => s[i] === seg)) break;
  }
  // Never treat the whole path as prefix — keep at least the leaf segment so a
  // single-folder section still buckets by something meaningful.
  return Math.min(i, Math.max(0, first.length - 1));
}

function subfolderKey(url: string, depth: number, prefixLen: number): string {
  const rest = pathSegments(url).slice(prefixLen);
  const key = rest.slice(0, Math.max(1, depth)).join("/");
  return key || "(root)";
}

function stratifiedSample<T extends { url: string }>(
  candidates: T[], n: number, depth: number,
): T[] {
  if (candidates.length <= n) return [...candidates];
  const prefixLen = commonPrefixLen(candidates.map((c) => c.url));
  const buckets = new Map<string, T[]>();
  for (const c of candidates) {
    const k = subfolderKey(c.url, depth, prefixLen);
    const arr = buckets.get(k);
    if (arr) arr.push(c);
    else buckets.set(k, [c]);
  }
  // Shuffle within each bucket (Fisher–Yates) so picks aren't URL-ordered.
  const lists = Array.from(buckets.values());
  for (const arr of lists) {
    for (let i = arr.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [arr[i], arr[j]] = [arr[j], arr[i]];
    }
  }
  // Round-robin across buckets so every subfolder is represented before any
  // bucket is drawn from twice.
  const out: T[] = [];
  let idx = 0;
  while (out.length < n && lists.some((l) => l.length)) {
    const list = lists[idx % lists.length];
    if (list.length) out.push(list.pop() as T);
    idx++;
  }
  return out;
}

type Detail = {
  vertical: string | null;
  page_type: string | null;
  label: string;
  region: string;
  engine: string;
  target: number;
  goldens: number;
  progress: number;
  process: { section_slug: string; prompt_route: string; base_only: boolean };
  status_counts: Record<string, number>;
  total_pages: number;
  pages: PageRow[];
};

// A toggle pill for one workflow stage, showing its live count.
function StageChip({ label, count, color, active, onClick }: {
  label: string; count: number; color: string; active: boolean; onClick: () => void;
}) {
  return (
    <span
      onClick={onClick}
      style={{
        display: "inline-flex", alignItems: "center", gap: 6, cursor: "pointer",
        fontSize: 12, fontWeight: 600, padding: "4px 11px", borderRadius: 999,
        border: "1px solid", borderColor: active ? color : "#e2e8f0",
        color: active ? "#fff" : "#475569", background: active ? color : "#fff",
        transition: "all .12s",
      }}
    >
      <span style={{
        width: 8, height: 8, borderRadius: 2, flexShrink: 0,
        background: active ? "rgba(255,255,255,0.85)" : color,
      }} />
      {label}
      <span style={{ color: active ? "rgba(255,255,255,0.85)" : "#94a3b8", fontWeight: 700 }}>{count}</span>
    </span>
  );
}

function SectionViewInner() {
  const { message, modal } = App.useApp();
  const sp = useSearchParams();
  const vertical = sp.get("v") || "";
  const pageType = sp.get("pt") || "";
  const region = sp.get("region") || "us";
  // The dashboard's filter state, forwarded so the "← All sections" link can
  // restore exactly what the user had filtered before drilling in.
  const returnQs = sp.get("return") || "";
  const allSectionsHref = returnQs ? `/content/workspace-det?${returnQs}` : "/content/workspace-det";

  const [detail, setDetail] = React.useState<Detail | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [selected, setSelected] = React.useState<React.Key[]>([]);
  const [busy, setBusy] = React.useState<string | null>(null);
  const [stageFilter, setStageFilter] = React.useState<StatusGroupKey | null>(null);
  const [batchN, setBatchN] = React.useState<number>(25);
  // How many URL subfolders deep to stratify the auto-sample by (1 = first
  // varying folder, 2 = folder/folder). Controls sample variety.
  const [sampleDepth, setSampleDepth] = React.useState<number>(1);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const params = React.useMemo(
    () => ({ vertical, page_type: pageType, region, engine: "deterministic" }),
    [vertical, pageType, region],
  );

  const load = React.useCallback(async (silent = false) => {
    if (!silent) setLoading(true);
    try {
      const r = await axios.get(`${getWBase()}/sections/detail`, { params });
      setDetail(r.data);
      return r.data as Detail;
    } catch {
      message.error("Failed to load section");
      return null;
    } finally {
      if (!silent) setLoading(false);
    }
  }, [params]);

  React.useEffect(() => { load(); }, [load]);

  // Reap runs left "running" by an interrupted server. older_than_minutes=0
  // clears everything in-progress now (manual button after an abort); the silent
  // mount call uses a safe age so it never kills a genuinely-fresh run.
  const reapStale = React.useCallback(async (allNow: boolean) => {
    const r = await axios.post(`${getCBase()}/runs/reap-stale`, {
      older_than_minutes: allNow ? 0 : 15, engine: "deterministic",
    });
    return (r.data?.reaped as number) ?? 0;
  }, []);

  React.useEffect(() => {
    reapStale(false).then((n) => { if (n > 0) load(true); }).catch(() => {});
  }, [reapStale, load]);

  // Poll while anything is still extracting (deterministic runs land fast, but a
  // freshly-queued batch shows a "Running" chip until the background task fills
  // in cards). failure.kind === "in_progress" is how a pending run surfaces.
  React.useEffect(() => {
    const anyRunning = (detail?.pages || []).some((p) => p.failure?.kind === "in_progress");
    if (anyRunning && !pollRef.current) {
      pollRef.current = setInterval(() => load(true), 3000);
    } else if (!anyRunning && pollRef.current) {
      clearInterval(pollRef.current); pollRef.current = null;
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [detail, load]);

  const pages = detail?.pages || [];

  const visiblePages = React.useMemo(
    () => (stageFilter ? pages.filter((p) => statusGroupOf(p.status) === stageFilter) : pages),
    [pages, stageFilter],
  );
  const stageCounts = React.useMemo(
    () => groupCounts(detail?.status_counts || {}),
    [detail],
  );

  const selectedRows = pages.filter((p) => selected.includes(p.url));
  const selUrls = selectedRows.map((p) => p.url);

  const selectFirstN = (n: number) => setSelected(visiblePages.slice(0, n).map((p) => p.url));
  const selectAllInView = () => setSelected(visiblePages.map((p) => p.url));
  const clearSelection = () => setSelected([]);

  // The not-yet-catalogued pages — what auto-sample draws from.
  const untriedPages = React.useMemo(
    () => pages.filter((p) => p.status === "untried"),
    [pages],
  );

  // Rows stuck mid-extraction (a "Running" chip that never resolves) — what the
  // Clear-stuck button targets.
  const inProgress = React.useMemo(
    () => pages.filter((p) => p.failure?.kind === "in_progress").length,
    [pages],
  );

  const pickStage = (k: StatusGroupKey | null) => { setStageFilter(k); setSelected([]); };

  // Path to the full per-run report (no basePath — Next prepends "/catalogue").
  // Rendered as a real <a> via next/link so the page supports middle-click /
  // cmd-click "open in new tab", not just same-tab SPA navigation.
  const runPath = (runId: number) => {
    const p = new URLSearchParams({ id: String(runId), v: vertical, pt: pageType, region });
    return `/content/workspace-det/run?${p.toString()}`;
  };

  const runAction = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); } finally { setBusy(null); }
  };

  // Soft guardrail: queueing a few hundred pages is fine, but it ties up the
  // box for a while, so confirm before a large batch. Returns false if the user
  // backs out. Small batches skip the prompt entirely.
  const CONFIRM_THRESHOLD = 150;
  const confirmLargeCatalogue = (n: number): Promise<boolean> => {
    if (n <= CONFIRM_THRESHOLD) return Promise.resolve(true);
    return new Promise((resolve) => {
      modal.confirm({
        title: `Catalogue ${n} pages?`,
        content: `This will queue ${n} pages for deterministic cataloguing. It runs in the background (you can watch the progress bar), but a batch this size can take a while and keeps the extractor busy.`,
        okText: `Catalogue ${n}`,
        cancelText: "Cancel",
        onOk: () => resolve(true),
        onCancel: () => resolve(false),
      });
    });
  };

  // The backend caps each /todo/catalogue call at 200 URLs, so split larger
  // selections (e.g. "catalogue every untried page" on a big section) into
  // sequential batches of 200. Returns the number actually queued (0 if the
  // user cancelled the large-batch confirm).
  const catalogueUrls = async (urls: string[]): Promise<number> => {
    if (!(await confirmLargeCatalogue(urls.length))) return 0;
    const CHUNK = 200;
    for (let i = 0; i < urls.length; i += CHUNK) {
      await axios.post(`${getCBase()}/todo/catalogue`, {
        urls: urls.slice(i, i + CHUNK), engine: "deterministic", concurrency: 20,
      });
    }
    return urls.length;
  };

  // Auto-sample: pick N untried pages SPREAD across URL subfolders (so repeated
  // samples don't keep drawing the same corner of the site) and catalogue them
  // deterministically in one click — the core "review efficiently" loop.
  const autoSample = () => runAction("sample", async () => {
    const urls = stratifiedSample(untriedPages, batchN, sampleDepth).map((p) => p.url);
    if (!urls.length) { message.info("No untried pages left to sample in this section"); return; }
    const queued = await catalogueUrls(urls);
    if (!queued) return;
    message.success(`Sampled ${queued} page(s) across subfolders — cataloguing deterministically`);
    setTimeout(() => load(true), 1200);
  });

  const bulkCatalogue = () => runAction("catalogue", async () => {
    if (!selUrls.length) return;
    const queued = await catalogueUrls(selUrls);
    if (!queued) return;
    message.success(`Queued ${queued} for deterministic cataloguing`);
    setTimeout(() => load(true), 1200);
  });

  // Re-catalogue ALL pages in this sub-section — including ones already
  // catalogued/approved/no-products — for a full refresh. Only pages mid-run are
  // skipped; the enqueue path also drops excluded/in-flight URLs.
  const reCatalogueAll = () => runAction("recatalogue", async () => {
    const urls = pages.filter((p) => p.failure?.kind !== "in_progress").map((p) => p.url);
    if (!urls.length) { message.info("No pages to re-catalogue in this section"); return; }
    const queued = await catalogueUrls(urls);
    if (!queued) return;
    message.success(`Queued ${queued} page(s) for re-cataloguing`);
    setTimeout(() => load(true), 1200);
  });

  const clearStuck = () => runAction("reap", async () => {
    const n = await reapStale(true);
    message.success(n ? `Cleared ${n} stuck run(s)` : "No stuck runs found");
    await load(true);
  });

  const bulkBlock = () => runAction("block", async () => {
    if (!selUrls.length) return;
    const r = await axios.post(`${getInvBase()}/block`, { urls: selUrls, reason: "blocked from deterministic section view" });
    message.success(`Blocked ${r.data.blocked} URL(s)`);
    setSelected([]);
    await load(true);
  });

  const columns: ColumnsType<PageRow> = [
    {
      title: "Page", dataIndex: "url", key: "url",
      render: (url: string, r: PageRow) => (
        <Space size={8}>
          {r.run_id ? (
            <Link href={runPath(r.run_id)} style={{ color: "#1e293b", fontSize: 13 }}>
              {urlLabel(url)}
            </Link>
          ) : (
            <span style={{ color: "#1e293b", fontSize: 13 }}>{urlLabel(url)}</span>
          )}
          <a href={url} target="_blank" rel="noreferrer" style={{ color: "#cbd5e1" }}><ExportOutlined /></a>
        </Space>
      ),
    },
    { title: "Status", dataIndex: "status", key: "status", width: 120,
      filters: Object.keys(STATUS_META).map((s) => ({ text: STATUS_META[s as PageStatus].label, value: s })),
      onFilter: (val, r) => r.status === val,
      render: (s: PageStatus, r: PageRow) => <StatusChip status={s} failure={r.failure} /> },
    { title: "Cards", dataIndex: "cards_returned", key: "cards", width: 70, align: "center",
      render: (n: number, r: PageRow) => r.run_id ? <Text style={{ fontSize: 12 }}>{n}</Text> : <Text type="secondary">—</Text> },
    {
      title: "", key: "open", width: 110, align: "right",
      render: (_: unknown, r: PageRow) => r.run_id ? (
        <Link
          href={runPath(r.run_id)}
          style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 13, fontWeight: 500, color: "#7c3aed" }}
        >
          <AppstoreOutlined /> Open
        </Link>
      ) : null,
    },
  ];

  if (loading && !detail) {
    return <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>;
  }

  const g = groupCounts(detail?.status_counts || {});
  const covered = g.catalogued + g.needs_fix + g.clean + g.approved + g.perfect;
  const coverPct = detail?.total_pages ? Math.round((covered / detail.total_pages) * 100) : 0;

  return (
    <div>
      <Link href={allSectionsHref} style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>
        ← All sections
      </Link>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-end", flexWrap: "wrap", gap: 16, margin: "10px 0 18px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>{detail?.label}</h1>
          <div style={{ marginTop: 6, display: "flex", gap: 10, alignItems: "center" }}>
            <Tag color="purple" style={{ marginInlineEnd: 0 }}>deterministic</Tag>
            <Tooltip title={`Cataloguing process: ${detail?.process.section_slug}`}>
              <span style={{ fontSize: 11, fontWeight: 600, color: "#7c3aed", background: "#f5f3ff", padding: "2px 8px", borderRadius: 6 }}>
                process: {detail?.process.section_slug}
              </span>
            </Tooltip>
            <Text type="secondary" style={{ fontSize: 12 }}>{detail?.total_pages} pages</Text>
          </div>
        </div>
        <div style={{ minWidth: 220 }}>
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 12, marginBottom: 4 }}>
            <span style={{ color: "#64748b" }}>Catalogued</span>
            <strong style={{ color: "#1e1b4b" }}>{covered} / {detail?.total_pages}</strong>
          </div>
          <Progress percent={coverPct} showInfo={false} strokeColor="#7c3aed" />
        </div>
      </div>

      <div style={{ background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: "14px 16px", marginBottom: 14 }}>
        <StatusFunnel counts={detail?.status_counts || {}} total={detail?.total_pages || 0} />
      </div>

      {/* Auto-sample: the headline action — pick N untried pages and catalogue them. */}
      <Alert
        type="success" showIcon icon={<ExperimentOutlined />}
        style={{ marginBottom: 14, borderColor: "#ddd6fe", background: "#faf8ff" }}
        message={
          <Space wrap align="center" size={10}>
            <span style={{ fontWeight: 600 }}>Auto-sample</span>
            <InputNumber
              min={1} max={500} value={batchN}
              onChange={(v) => setBatchN(typeof v === "number" ? v : 25)}
              style={{ width: 88 }}
            />
            <Tooltip title="Spread the sample across URL subfolders so you don't keep seeing the same kind of page. 1 = first varying folder, 2 = folder/folder.">
              <Segmented
                size="small"
                value={sampleDepth}
                onChange={(v) => setSampleDepth(Number(v))}
                options={[
                  { label: "by subfolder", value: 1 },
                  { label: "subfolder/subfolder", value: 2 },
                ]}
              />
            </Tooltip>
            <Button
              type="primary" icon={<ThunderboltOutlined />}
              loading={busy === "sample"} disabled={!untriedPages.length}
              onClick={autoSample}
            >
              Sample {Math.min(batchN, untriedPages.length)} & catalogue
            </Button>
            <Text type="secondary" style={{ fontSize: 12 }}>
              {untriedPages.length} untried remaining
            </Text>
          </Space>
        }
      />

      {/* Stage filter chips. */}
      <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", marginBottom: 12 }}>
        <StageChip label="All" count={detail?.total_pages || 0} active={stageFilter === null} color="#7c3aed" onClick={() => pickStage(null)} />
        {STATUS_GROUPS.map((grp) => (
          <StageChip
            key={grp.key}
            label={grp.label}
            count={stageCounts[grp.key]}
            color={grp.color}
            active={stageFilter === grp.key}
            onClick={() => pickStage(stageFilter === grp.key ? null : grp.key)}
          />
        ))}
      </div>

      {/* Manual batch selection. */}
      <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap", marginBottom: 12 }}>
        <Space.Compact>
          <InputNumber
            min={1} max={2000} value={batchN}
            onChange={(v) => setBatchN(typeof v === "number" ? v : 25)}
            style={{ width: 88 }}
          />
          <Button onClick={() => selectFirstN(batchN)} disabled={!visiblePages.length}>
            Select {batchN}
          </Button>
        </Space.Compact>
        <Button size="small" type="text" onClick={selectAllInView} disabled={!visiblePages.length}>
          Select all in view ({visiblePages.length})
        </Button>
        {selected.length > 0 && (
          <>
            <Button size="small" type="text" onClick={clearSelection}>Clear</Button>
            <Text type="secondary" style={{ fontSize: 12 }}>{selected.length} selected</Text>
          </>
        )}
      </div>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 12, gap: 12, flexWrap: "wrap" }}>
        <Space wrap>
          <Button
            type="primary" icon={<ThunderboltOutlined />} disabled={!selected.length}
            loading={busy === "catalogue"} onClick={bulkCatalogue}
          >Catalogue{selUrls.length ? ` (${selUrls.length})` : ""}</Button>
          <Popconfirm
            title={`Block ${selUrls.length} URL(s)?`}
            description="They'll be hidden from the workspace and skipped by cataloguing. Reversible from URL inventory."
            onConfirm={bulkBlock} okText="Block" disabled={!selUrls.length}
          >
            <Button danger icon={<StopOutlined />} disabled={!selUrls.length} loading={busy === "block"}>
              Block{selUrls.length ? ` (${selUrls.length})` : ""}
            </Button>
          </Popconfirm>
        </Space>
        <Space>
          {inProgress > 0 && (
            <Popconfirm
              title={`Clear ${inProgress} stuck run(s)?`}
              description="Marks runs still showing 'Running' as failed. Use after aborting a batch or stopping the server."
              onConfirm={clearStuck} okText="Clear"
            >
              <Button danger icon={<ClearOutlined />} loading={busy === "reap"}>
                Clear stuck ({inProgress})
              </Button>
            </Popconfirm>
          )}
          <Popconfirm
            title={`Re-catalogue all ${pages.filter((p) => p.failure?.kind !== "in_progress").length} page(s)?`}
            description="Re-runs the deterministic extractor on every page in this section, including ones already catalogued or approved."
            onConfirm={reCatalogueAll} okText="Re-catalogue all"
            disabled={!pages.length}
          >
            <Button icon={<ThunderboltOutlined />} loading={busy === "recatalogue"} disabled={!pages.length}>
              Re-catalogue all
            </Button>
          </Popconfirm>
          <Button icon={<ReloadOutlined />} onClick={() => load()}>Refresh</Button>
        </Space>
      </div>

      <Table
        dataSource={visiblePages}
        rowKey="url"
        columns={columns}
        size="small"
        loading={loading}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: true, pageSizeOptions: ["25", "50", "100", "200"] }}
        rowSelection={{ selectedRowKeys: selected, onChange: setSelected, preserveSelectedRowKeys: true }}
        locale={{ emptyText: <Empty description={stageFilter ? "No pages in this stage" : "No pages in this section"} /> }}
        style={{ background: "#fff", borderRadius: 12, overflow: "hidden", border: "1px solid #e8ebf2" }}
      />
    </div>
  );
}

export default function DeterministicSectionPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <SectionViewInner />
    </Suspense>
  );
}
