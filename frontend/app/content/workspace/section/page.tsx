"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams, useRouter } from "next/navigation";
import axios from "axios";
import {
  Table, Button, Space, Tag, Tooltip, Drawer, Spin, Empty, Progress, App,
  Popconfirm, Typography, InputNumber, Dropdown,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ThunderboltOutlined, SafetyCertificateOutlined, StarFilled, ReloadOutlined,
  CheckOutlined, ExportOutlined, AppstoreOutlined, RobotOutlined, StopOutlined,
  DownOutlined,
} from "@ant-design/icons";
import {
  getWBase, getCBase, getRBase, getIBase, getInvBase, PageRow, PageStatus, StatusChip, StatusFunnel, STATUS_META,
  STATUS_GROUPS, StatusGroupKey, statusGroupOf, groupCounts,
  urlLabel, ValidationReview, RunFull, verdictTag,
} from "../shared";

const { Text } = Typography;
const REVIEWER = "workspace";

type Detail = {
  vertical: string | null;
  page_type: string | null;
  label: string;
  region: string;
  target: number;
  goldens: number;
  progress: number;
  process: { section_slug: string; prompt_route: string; base_only: boolean };
  status_counts: Record<string, number>;
  total_pages: number;
  pages: PageRow[];
};

function validationCell(p: PageRow) {
  const v = p.validation;
  if (!v?.present) return <Text type="secondary" style={{ fontSize: 12 }}>—</Text>;
  if (v.status === "queued" || v.status === "running") return <Tag color="processing">running</Tag>;
  if (v.status === "failed") return <Tag color="default">error</Tag>;
  return (
    <Space size={6}>
      {verdictTag(v.verdict)}
      {v.mode === "dual" && (v.total ?? 0) > 0 && (
        <Tooltip title={`${v.agreed ?? 0} agreed of ${v.total} issues`}>
          <Text style={{ fontSize: 11, color: "#64748b" }}>{v.agreed ?? 0}/{v.total}</Text>
        </Tooltip>
      )}
    </Space>
  );
}

// A toggle pill for one workflow stage, showing its live count. Tinted with the
// stage colour when active so the filter bar reads as a colour-coded funnel.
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
  const { message } = App.useApp();
  const sp = useSearchParams();
  const router = useRouter();
  const vertical = sp.get("v") || "";
  const pageType = sp.get("pt") || "";
  const region = sp.get("region") || "us";

  const [detail, setDetail] = React.useState<Detail | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [selected, setSelected] = React.useState<React.Key[]>([]);
  const [busy, setBusy] = React.useState<string | null>(null);
  const [drawerRun, setDrawerRun] = React.useState<number | null>(null);
  // Workflow controls: which stage to show, and how many to grab per batch.
  const [stageFilter, setStageFilter] = React.useState<StatusGroupKey | null>(null);
  const [batchN, setBatchN] = React.useState<number>(50);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const params = React.useMemo(
    () => ({ vertical, page_type: pageType, region }),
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

  // Poll while anything is validating.
  React.useEffect(() => {
    const anyRunning = (detail?.pages || []).some(
      (p) => p.validation?.status === "queued" || p.validation?.status === "running",
    );
    if (anyRunning && !pollRef.current) {
      pollRef.current = setInterval(() => load(true), 5000);
    } else if (!anyRunning && pollRef.current) {
      clearInterval(pollRef.current); pollRef.current = null;
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [detail, load]);

  const pages = detail?.pages || [];

  // Stage filter: collapse the 8 statuses into the 6 workflow stages and show
  // only the picked one (null = all). This is what lets the user hide
  // already-catalogued/validated/approved and isolate "the next 50 to do".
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
  const selRunIds = selectedRows.map((p) => p.run_id).filter((x): x is number => x != null);

  // Batch selection helpers operate on the *currently filtered* view so
  // "Select 50" grabs the first 50 of whatever stage is showing.
  const selectFirstN = (n: number) => setSelected(visiblePages.slice(0, n).map((p) => p.url));
  const selectAllInView = () => setSelected(visiblePages.map((p) => p.url));
  const clearSelection = () => setSelected([]);

  // The catalogued-but-not-yet-validated pages — the exact set you want to fire
  // a bulk Validate at. Excludes "validating" (already in flight) and anything
  // further down the funnel. The button also flips the view to show them.
  const cataloguedUnvalidated = React.useMemo(
    () => pages.filter((p) => p.status === "catalogued"),
    [pages],
  );
  const selectAllCatalogued = () => {
    setStageFilter("catalogued");
    setSelected(cataloguedUnvalidated.map((p) => p.url));
  };

  // Changing the stage filter clears the selection so actions never silently
  // operate on rows that are no longer visible.
  const pickStage = (k: StatusGroupKey | null) => { setStageFilter(k); setSelected([]); };

  // Pages worth handing to the self-improvement loop: use the selection if any,
  // otherwise default to everything currently flagged "needs fix".
  const improveUrls = (selUrls.length
    ? selUrls
    : pages.filter((p) => p.status === "needs_fix").map((p) => p.url));
  const improveHref = `/content/workspace/improve?mode=manual&urls=${encodeURIComponent(improveUrls.join(","))}`;

  // One-click section auto-heal: pick N pages, heal the extractor, catalogue + validate.
  const autoHealHref =
    `/content/workspace/improve?mode=section&autostart=1&count=10` +
    `&v=${encodeURIComponent(vertical)}&pt=${encodeURIComponent(pageType)}&region=${region}`;

  // Variant that only heals pages already validated-with-issues (needs_fix).
  // Sizes the batch to the number flagged (capped) so it grabs them all.
  const needsFixCount = stageCounts.needs_fix || 0;
  const autoHealNeedsFixHref =
    `/content/workspace/improve?mode=section&autostart=1&only_status=needs_fix` +
    `&count=${Math.min(Math.max(needsFixCount, 1), 30)}` +
    `&v=${encodeURIComponent(vertical)}&pt=${encodeURIComponent(pageType)}&region=${region}`;

  const runAction = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); } finally { setBusy(null); }
  };

  const bulkCatalogue = () => runAction("catalogue", async () => {
    if (!selUrls.length) return;
    await axios.post(`${getCBase()}/todo/catalogue`, { urls: selUrls });
    message.success(`Queued ${selUrls.length} for cataloguing`);
    setTimeout(() => load(true), 1500);
  });

  const bulkValidate = () => runAction("validate", async () => {
    if (!selRunIds.length) { message.warning("Selected pages have no catalogued run to validate"); return; }
    const r = await axios.post(`${getWBase()}/validate-dual`, { run_ids: selRunIds });
    message.success(`Queued ${r.data.queued} dual validation(s)`);
    setTimeout(() => load(true), 800);
  });

  const bulkApprove = () => runAction("approve", async () => {
    if (!selRunIds.length) { message.warning("No catalogued runs selected"); return; }
    await Promise.all(selRunIds.map((id) =>
      axios.post(`${getCBase()}/review/runs/${id}/human-review`, { status: "pass", reviewer: REVIEWER })));
    message.success(`Approved ${selRunIds.length} run(s)`);
    await load(true);
  });

  // Prune: block the selected URLs so they vanish from the workspace and are
  // skipped by cataloguing + heal. Reversible from the URL inventory page.
  const bulkBlock = () => runAction("block", async () => {
    if (!selUrls.length) return;
    const r = await axios.post(`${getInvBase()}/block`, { urls: selUrls, reason: "blocked from section view" });
    message.success(`Blocked ${r.data.blocked} URL(s)`);
    setSelected([]);
    await load(true);
  });

  const bulkFreeze = () => runAction("freeze", async () => {
    if (!selRunIds.length) { message.warning("No catalogued runs selected"); return; }
    const results = await Promise.allSettled(selRunIds.map((id) =>
      axios.post(`${getRBase()}/fixtures/capture`, { run_id: id, allow_unapproved: true })));
    const ok = results.filter((r) => r.status === "fulfilled").length;
    const failed = results.length - ok;
    if (ok) message.success(`Froze ${ok} golden${ok === 1 ? "" : "s"}`);
    if (failed) message.warning(`${failed} could not be frozen`);
    setSelected([]);
    await load(true);
  });

  const columns: ColumnsType<PageRow> = [
    {
      title: "Page", dataIndex: "url", key: "url",
      render: (url: string, r: PageRow) => (
        <Space size={8}>
          {r.is_golden && <StarFilled style={{ color: "#eab308" }} />}
          <a onClick={() => r.run_id && setDrawerRun(r.run_id)} style={{ cursor: r.run_id ? "pointer" : "default", color: "#1e293b", fontSize: 13 }}>
            {urlLabel(url)}
          </a>
          <Tooltip title="Open live page">
            <a href={url} target="_blank" rel="noreferrer" style={{ color: "#cbd5e1" }}><ExportOutlined /></a>
          </Tooltip>
        </Space>
      ),
    },
    { title: "Status", dataIndex: "status", key: "status", width: 120,
      filters: Object.keys(STATUS_META).map((s) => ({ text: STATUS_META[s as PageStatus].label, value: s })),
      onFilter: (val, r) => r.status === val,
      render: (s: PageStatus, r: PageRow) => <StatusChip status={s} failure={r.failure} /> },
    { title: "Cards", dataIndex: "cards_returned", key: "cards", width: 70, align: "center",
      render: (n: number, r: PageRow) => r.run_id ? <Text style={{ fontSize: 12 }}>{n}</Text> : <Text type="secondary">—</Text> },
    { title: "Validation", key: "validation", width: 150, render: (_: unknown, r: PageRow) => validationCell(r) },
    {
      title: "", key: "open", width: 150, align: "right",
      render: (_: unknown, r: PageRow) => r.run_id ? (
        <Space size={2}>
          <Tooltip title="Quick view (side panel)">
            <Button size="small" type="text" icon={<AppstoreOutlined />} onClick={() => setDrawerRun(r.run_id!)} />
          </Tooltip>
          <Link
            href={`/content/workspace/run?id=${r.run_id}&v=${encodeURIComponent(vertical)}&pt=${encodeURIComponent(pageType)}&region=${region}`}
            style={{ fontSize: 12, color: "#6366f1", fontWeight: 600, textDecoration: "none", padding: "2px 8px" }}
          >
            Open run <ExportOutlined style={{ fontSize: 10 }} />
          </Link>
        </Space>
      ) : null,
    },
  ];

  if (loading && !detail) {
    return <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>;
  }

  return (
    <div>
      <Link href={`/content/workspace`} style={{ fontSize: 12, color: "#6366f1", textDecoration: "none" }}>
        ← All sections
      </Link>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-end", flexWrap: "wrap", gap: 16, margin: "10px 0 18px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>{detail?.label}</h1>
          <div style={{ marginTop: 6, display: "flex", gap: 10, alignItems: "center" }}>
            <Tooltip title={`Cataloguing process: ${detail?.process.section_slug}${detail?.process.base_only ? " (base prompt)" : ` · route ${detail?.process.prompt_route}`}`}>
              <span style={{ fontSize: 11, fontWeight: 600, color: "#6366f1", background: "#eef2ff", padding: "2px 8px", borderRadius: 6 }}>
                process: {detail?.process.section_slug}
              </span>
            </Tooltip>
            <Text type="secondary" style={{ fontSize: 12 }}>{detail?.total_pages} pages</Text>
          </div>
        </div>
        <div style={{ minWidth: 220 }}>
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 12, marginBottom: 4 }}>
            <span style={{ color: "#64748b" }}>Perfect pages</span>
            <strong style={{ color: detail && detail.goldens >= detail.target ? "#15803d" : "#1e1b4b" }}>
              {detail?.goldens} / {detail?.target}
            </strong>
          </div>
          <Progress
            percent={detail ? Math.round(Math.min(detail.goldens / detail.target, 1) * 100) : 0}
            showInfo={false}
            strokeColor={detail && detail.goldens >= detail.target ? "#15803d" : "#4338ca"}
          />
        </div>
      </div>

      {/* Full-width progress readout: the fill bar plus a labelled count per stage. */}
      <div style={{ background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: "14px 16px", marginBottom: 14 }}>
        <StatusFunnel counts={detail?.status_counts || {}} total={detail?.total_pages || 0} />
      </div>

      {/* Stage filter chips — click one to isolate that stage of the loop. */}
      <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", marginBottom: 12 }}>
        <StageChip label="All" count={detail?.total_pages || 0} active={stageFilter === null} color="#4338ca" onClick={() => pickStage(null)} />
        {STATUS_GROUPS.map((g) => (
          <StageChip
            key={g.key}
            label={g.label}
            count={stageCounts[g.key]}
            color={g.color}
            active={stageFilter === g.key}
            onClick={() => pickStage(stageFilter === g.key ? null : g.key)}
          />
        ))}
      </div>

      {/* Batch selection: grab the first N of the current view in one click. */}
      <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap", marginBottom: 12 }}>
        <Space.Compact>
          <InputNumber
            min={1} max={2000} value={batchN}
            onChange={(v) => setBatchN(typeof v === "number" ? v : 50)}
            style={{ width: 88 }}
          />
          <Button onClick={() => selectFirstN(batchN)} disabled={!visiblePages.length}>
            Select {batchN}
          </Button>
        </Space.Compact>
        <Button size="small" type="text" onClick={selectAllInView} disabled={!visiblePages.length}>
          Select all in view ({visiblePages.length})
        </Button>
        <Button
          size="small" icon={<SafetyCertificateOutlined />}
          onClick={selectAllCatalogued} disabled={!cataloguedUnvalidated.length}
        >
          Select all Catalogued ({cataloguedUnvalidated.length})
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
          <Button
            icon={<SafetyCertificateOutlined />} disabled={!selRunIds.length}
            loading={busy === "validate"} onClick={bulkValidate}
          >Validate{selRunIds.length ? ` (${selRunIds.length})` : ""}</Button>
          <Button
            icon={<CheckOutlined />} disabled={!selRunIds.length}
            loading={busy === "approve"} onClick={bulkApprove}
          >Approve</Button>
          <Popconfirm
            title="Freeze selected runs as goldens?"
            description="Captures the current cards + HTML as the section's ground truth."
            onConfirm={bulkFreeze} okText="Freeze" disabled={!selRunIds.length}
          >
            <Button icon={<StarFilled />} disabled={!selRunIds.length} loading={busy === "freeze"}>Freeze golden</Button>
          </Popconfirm>
          <Popconfirm
            title={`Block ${selUrls.length} URL(s)?`}
            description="They'll be hidden from the workspace and skipped by cataloguing + heal. Reversible from URL inventory."
            onConfirm={bulkBlock} okText="Block" disabled={!selUrls.length}
          >
            <Button danger icon={<StopOutlined />} disabled={!selUrls.length} loading={busy === "block"}>
              Block{selUrls.length ? ` (${selUrls.length})` : ""}
            </Button>
          </Popconfirm>
        </Space>
        <Space>
          <Tooltip title="Auto-select 10 pages (worst status first), heal the extractor until each validates clean, then catalogue + validate them into the workspace. Use the menu to heal only pages already flagged needs-fix.">
            <Dropdown.Button
              icon={<DownOutlined />}
              onClick={() => router.push(autoHealHref)}
              menu={{
                items: [
                  {
                    key: "needs_fix",
                    icon: <SafetyCertificateOutlined />,
                    disabled: !needsFixCount,
                    label: `Heal needs-fix only (${needsFixCount})`,
                  },
                ],
                onClick: ({ key }) => {
                  if (key === "needs_fix") router.push(autoHealNeedsFixHref);
                },
              }}
            >
              <RobotOutlined /> Auto-heal section
            </Dropdown.Button>
          </Tooltip>
          <Tooltip title={improveUrls.length
            ? `Hand ${improveUrls.length} selected/flagged page(s) to the Claude Agent SDK to diagnose and fix`
            : "No pages selected or flagged needs-fix"}>
            <Link
              href={improveHref}
              style={{ pointerEvents: improveUrls.length ? "auto" : "none" }}
            >
              <Button icon={<RobotOutlined />} disabled={!improveUrls.length}>
                Improve selected{improveUrls.length ? ` (${improveUrls.length})` : ""}
              </Button>
            </Link>
          </Tooltip>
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

      <PageDrawer
        runId={drawerRun}
        onClose={() => setDrawerRun(null)}
        onChanged={() => load(true)}
      />
    </div>
  );
}

function PageDrawer({ runId, onClose, onChanged }: { runId: number | null; onClose: () => void; onChanged: () => void }) {
  const { message } = App.useApp();
  const router = useRouter();
  const [run, setRun] = React.useState<RunFull | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [busy, setBusy] = React.useState<string | null>(null);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const fetchRun = React.useCallback(async (id: number, silent = false) => {
    if (!silent) setLoading(true);
    try {
      const r = await axios.get(`${getCBase()}/runs/${id}`);
      setRun(r.data);
      return r.data as RunFull;
    } finally {
      if (!silent) setLoading(false);
    }
  }, []);

  React.useEffect(() => {
    if (runId == null) { setRun(null); return; }
    fetchRun(runId);
  }, [runId, fetchRun]);

  React.useEffect(() => {
    const st = run?.validation?.status;
    const running = st === "queued" || st === "running";
    if (running && runId != null && !pollRef.current) {
      pollRef.current = setInterval(() => fetchRun(runId, true), 4000);
    } else if (!running && pollRef.current) {
      clearInterval(pollRef.current); pollRef.current = null;
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [run, runId, fetchRun]);

  const act = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); onChanged(); } catch { message.error("Action failed"); } finally { setBusy(null); }
  };

  const validate = () => runId && act("validate", async () => {
    await axios.post(`${getCBase()}/runs/${runId}/validate-dual`, {});
    await fetchRun(runId, true);
    message.info("Dual validation queued");
  });
  const approve = () => runId && act("approve", async () => {
    await axios.post(`${getCBase()}/review/runs/${runId}/human-review`, { status: "pass", reviewer: REVIEWER });
    await fetchRun(runId, true);
    message.success("Approved");
  });
  const freeze = () => runId && act("freeze", async () => {
    await axios.post(`${getRBase()}/fixtures/capture`, { run_id: runId, allow_unapproved: true });
    await fetchRun(runId, true);
    message.success("Frozen as golden");
  });
  // Spot-check fix: heal just this page via a single-target manual campaign,
  // then jump to the improve view to watch the agent work.
  const fix = () => run && act("fix", async () => {
    const r = await axios.post(`${getIBase()}/campaign`, { target_urls: [run.url], max_rounds: 3 });
    const newJob = r.data?.job_id;
    if (newJob) {
      message.success("Fix campaign launched — opening the heal view");
      router.push(`/content/workspace/improve?mode=manual&job=${encodeURIComponent(newJob)}`);
    } else {
      message.error("Fix did not return a job");
    }
  });

  const cards = run?.cards || [];
  const cardCols: ColumnsType<Record<string, unknown>> = [
    { title: "#", key: "i", width: 40, render: (_: unknown, __: unknown, i: number) => <Text type="secondary">{i}</Text> },
    { title: "Type", dataIndex: "card_type", key: "t", width: 130, render: (v: unknown) => <Tag>{String(v ?? "—")}</Tag> },
    { title: "Brand", dataIndex: "brand_name", key: "b", render: (v: unknown) => <Text style={{ fontSize: 12 }}>{String(v ?? "—")}</Text> },
    { title: "Product", dataIndex: "product_name", key: "p", render: (v: unknown) => <Text style={{ fontSize: 12 }}>{String(v ?? "—")}</Text> },
    { title: "$", dataIndex: "is_monetised", key: "m", width: 44, align: "center",
      render: (v: unknown) => v ? <Tag color="green" style={{ marginInlineEnd: 0 }}>$</Tag> : null },
  ];

  return (
    <Drawer
      open={runId != null}
      onClose={onClose}
      width={760}
      title={run ? (
        <Space size={10}>
          <span style={{ fontWeight: 700 }}>Run #{run.id}</span>
          <a href={run.url} target="_blank" rel="noreferrer" style={{ fontSize: 12, fontWeight: 400 }}>
            {urlLabel(run.url)} <ExportOutlined />
          </a>
        </Space>
      ) : "Page"}
      extra={
        <Space>
          <Button size="small" icon={<SafetyCertificateOutlined />} loading={busy === "validate"} onClick={validate}>Validate</Button>
          <Button size="small" icon={<CheckOutlined />} loading={busy === "approve"} onClick={approve}>Approve</Button>
          <Popconfirm
            title="Heal this page?"
            description="Runs the self-improvement agent on just this page and opens the heal view."
            onConfirm={fix} okText="Fix"
          >
            <Button size="small" icon={<RobotOutlined />} loading={busy === "fix"}>Fix</Button>
          </Popconfirm>
          <Popconfirm title="Freeze as golden?" onConfirm={freeze} okText="Freeze">
            <Button size="small" type="primary" icon={<StarFilled />} loading={busy === "freeze"}>Golden</Button>
          </Popconfirm>
        </Space>
      }
    >
      {loading && !run ? (
        <div style={{ textAlign: "center", padding: 60 }}><Spin /></div>
      ) : run ? (
        <Space direction="vertical" size={20} style={{ width: "100%" }}>
          <div>
            <SectionLabel>Extracted cards ({cards.length})</SectionLabel>
            <Table
              dataSource={cards.map((c, i) => ({ ...c, _k: i }))}
              rowKey="_k" columns={cardCols} size="small" pagination={false}
              locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No cards" /> }}
            />
          </div>
          <div>
            <SectionLabel>Automated review (dual checker)</SectionLabel>
            <ValidationReview validation={run.validation} />
          </div>
        </Space>
      ) : null}
    </Drawer>
  );
}

function SectionLabel({ children }: { children: React.ReactNode }) {
  return <div style={{ fontSize: 13, fontWeight: 700, color: "#1e1b4b", marginBottom: 8 }}>{children}</div>;
}

export default function SectionPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <SectionViewInner />
    </Suspense>
  );
}
