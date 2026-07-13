"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import axios from "axios";
import {
  Button, Space, Tag, Tooltip, Spin, Empty, Input, App, Typography,
  Collapse, Alert, Timeline, Card, Statistic, Badge, Segmented, InputNumber,
  Steps, Table,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  RobotOutlined, ThunderboltOutlined, StopOutlined, ReloadOutlined,
  CheckCircleOutlined, CloseCircleOutlined, WarningOutlined, FileOutlined,
  BranchesOutlined, SafetyCertificateOutlined, ExportOutlined, AppstoreOutlined,
  SearchOutlined, StarFilled, ArrowLeftOutlined,
} from "@ant-design/icons";
import {
  getIBase, getWBase, ImproveJob, ImproveTarget, ImproveRound, ImprovePersist,
  SectionCard, SectionPreviewPage, PageStatus, StatusChip, StatusBar,
  urlLabel, verdictTag,
} from "../shared";

const { Text, Paragraph } = Typography;

type Region = "us" | "uk" | "ca" | "au" | "all";

// ─── target status presentation ─────────────────────────────────────────────────

const TARGET_STATUS: Record<string, { label: string; color: string }> = {
  running:        { label: "Running",       color: "processing" },
  fixed:          { label: "Fixed",         color: "success" },
  already_clean:  { label: "Already clean", color: "default" },
  max_rounds:     { label: "Gave up",       color: "warning" },
  no_edit:        { label: "No edit",       color: "default" },
  stopped:        { label: "Stopped",       color: "default" },
  error:          { label: "Error",         color: "error" },
};

function jobStatusTag(status: string) {
  switch (status) {
    case "done": return <Tag icon={<CheckCircleOutlined />} color="success">Done</Tag>;
    case "running": return <Tag icon={<Spin size="small" />} color="processing">Running</Tag>;
    case "pending": return <Tag color="default">Pending</Tag>;
    case "stopped": return <Tag icon={<StopOutlined />} color="warning">Stopped</Tag>;
    case "error": return <Tag icon={<CloseCircleOutlined />} color="error">Error</Tag>;
    default: return <Tag>{status}</Tag>;
  }
}

// ─── section picker (step 1) ─────────────────────────────────────────────────────

function ProgressRing({ value, target }: { value: number; target: number }) {
  const pct = Math.min(value / target, 1);
  const size = 46, stroke = 5, r = (size - stroke) / 2, c = 2 * Math.PI * r;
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
      <div style={{ position: "absolute", inset: 0, display: "flex", flexDirection: "column", alignItems: "center", justifyContent: "center", lineHeight: 1 }}>
        {done
          ? <StarFilled style={{ color: "#15803d", fontSize: 16 }} />
          : <><span style={{ fontSize: 13, fontWeight: 800, color: "#1e293b" }}>{value}</span>
             <span style={{ fontSize: 8, color: "#94a3b8" }}>/ {target}</span></>}
      </div>
    </div>
  );
}

function SectionPickerCard({ s, onPick }: { s: SectionCard; onPick: () => void }) {
  const todo = (s.status_counts.untried || 0) + (s.status_counts.failed || 0);
  return (
    <div
      onClick={onPick}
      style={{
        background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14,
        padding: 16, cursor: "pointer", transition: "box-shadow .15s, transform .15s, border-color .15s",
        display: "flex", flexDirection: "column", gap: 12,
      }}
      onMouseEnter={(e) => { e.currentTarget.style.boxShadow = "0 8px 24px rgba(30,27,75,0.08)"; e.currentTarget.style.borderColor = "#c7d2fe"; e.currentTarget.style.transform = "translateY(-2px)"; }}
      onMouseLeave={(e) => { e.currentTarget.style.boxShadow = "none"; e.currentTarget.style.borderColor = "#e8ebf2"; e.currentTarget.style.transform = "none"; }}
    >
      <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
        <ProgressRing value={s.goldens} target={s.target} />
        <div style={{ minWidth: 0, flex: 1 }}>
          <div style={{ fontSize: 14, fontWeight: 700, color: "#1e1b4b", whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
            {s.label}
          </div>
          <div style={{ fontSize: 12, color: "#94a3b8", marginTop: 2 }}>
            {s.total_pages} page{s.total_pages === 1 ? "" : "s"} · {s.goldens} perfect
          </div>
        </div>
      </div>
      <StatusBar counts={s.status_counts} total={s.total_pages} />
      <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, color: "#64748b" }}>
        <span>{todo} to catalogue</span>
        <span style={{ color: "#4338ca", fontWeight: 600 }}>Auto-heal →</span>
      </div>
    </div>
  );
}

function SectionPicker({
  region, setRegion, sections, loading, onPick,
}: {
  region: Region; setRegion: (r: Region) => void;
  sections: SectionCard[]; loading: boolean; onPick: (s: SectionCard) => void;
}) {
  const [q, setQ] = React.useState("");
  const filtered = sections.filter(
    (s) => !q.trim() || s.label.toLowerCase().includes(q.trim().toLowerCase()),
  );
  return (
    <div>
      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 16, flexWrap: "wrap" }}>
        <Segmented
          value={region}
          onChange={(v) => setRegion(v as Region)}
          options={[
            { label: "US", value: "us" }, { label: "UK", value: "uk" },
            { label: "CA", value: "ca" }, { label: "AU", value: "au" }, { label: "All", value: "all" },
          ]}
        />
        <Input
          allowClear prefix={<SearchOutlined />} placeholder="Filter sections"
          value={q} onChange={(e) => setQ(e.target.value)} style={{ width: 240 }}
        />
      </div>
      {loading && !sections.length ? (
        <div style={{ textAlign: "center", padding: 60 }}><Spin /></div>
      ) : filtered.length === 0 ? (
        <Empty description="No sections in this region" style={{ padding: 50 }} />
      ) : (
        <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(300px, 1fr))", gap: 14, opacity: loading ? 0.6 : 1 }}>
          {filtered.map((s) => <SectionPickerCard key={s.key} s={s} onPick={() => onPick(s)} />)}
        </div>
      )}
    </div>
  );
}

// ─── review step (step 2) ────────────────────────────────────────────────────────

function ReviewStep({
  section, count, setCount, onlyStatus, setOnlyStatus, preview, loading, launching, onBack, onStart,
}: {
  section: SectionCard; count: number; setCount: (n: number) => void;
  onlyStatus: string | null; setOnlyStatus: (s: string | null) => void;
  preview: SectionPreviewPage[] | null; loading: boolean; launching: boolean;
  onBack: () => void; onStart: () => void;
}) {
  const needsFix = onlyStatus === "needs_fix";
  return (
    <div>
      <Space style={{ marginBottom: 14 }} size={12} wrap align="center">
        <Button icon={<ArrowLeftOutlined />} onClick={onBack} disabled={launching}>Back</Button>
        <Text strong style={{ fontSize: 15, color: "#1e1b4b" }}>{section.label}</Text>
        <Tag color="default">{section.total_pages} pages in section</Tag>
      </Space>

      <Card size="small" style={{ marginBottom: 16, border: "1px solid #e8ebf2" }}>
        <Space size={16} wrap align="end">
          <div>
            <Text strong style={{ fontSize: 13, display: "block", marginBottom: 4 }}>Which pages</Text>
            <Segmented
              value={needsFix ? "needs_fix" : "worst"}
              onChange={(v) => setOnlyStatus(v === "needs_fix" ? "needs_fix" : null)}
              disabled={launching}
              options={[
                { label: "Worst status first", value: "worst" },
                { label: "Needs-fix only", value: "needs_fix" },
              ]}
            />
          </div>
          <div>
            <Text strong style={{ fontSize: 13, display: "block", marginBottom: 4 }}>Pages to heal</Text>
            <InputNumber min={1} max={30} value={count} onChange={(v) => setCount(v || 10)} disabled={launching} />
          </div>
          <Button
            type="primary" icon={<ThunderboltOutlined />}
            loading={launching} disabled={loading || !(preview?.length)}
            onClick={onStart}
          >
            Start auto-heal{preview?.length ? ` (${preview.length} pages)` : ""}
          </Button>
        </Space>
        <Text type="secondary" style={{ fontSize: 11, display: "block", marginTop: 8 }}>
          {needsFix
            ? "Only pages already validated-with-issues (needs-fix) are healed, worst first."
            : "Worst-status pages are picked first."}{" "}
          Each is healed, then catalogued + dual-validated into the workspace. Nothing is committed
          and no goldens are frozen — you do the final approve.
        </Text>
      </Card>

      <Text strong style={{ fontSize: 14, color: "#1e1b4b", display: "block", marginBottom: 8 }}>
        Selected pages {preview ? `(${preview.length})` : ""}
      </Text>
      {loading ? (
        <div style={{ textAlign: "center", padding: 40 }}><Spin /></div>
      ) : (
        <div style={{ background: "#fff", borderRadius: 10, border: "1px solid #e8ebf2", overflow: "hidden" }}>
          {(preview || []).map((p, i) => (
            <div
              key={p.url}
              style={{
                display: "flex", alignItems: "center", gap: 12, padding: "10px 14px",
                borderTop: i === 0 ? "none" : "1px solid #f1f5f9",
              }}
            >
              <span style={{ fontSize: 12, color: "#94a3b8", width: 22 }}>{i + 1}</span>
              {p.is_golden && <StarFilled style={{ color: "#eab308" }} />}
              <Text style={{ flex: 1, fontSize: 13, minWidth: 0 }} ellipsis={{ tooltip: p.url }}>
                {urlLabel(p.url)}
              </Text>
              <Text type="secondary" style={{ fontSize: 12 }}>{p.cards_returned || 0} cards</Text>
              <StatusChip status={p.status as PageStatus} />
              <a href={p.url} target="_blank" rel="noreferrer" style={{ color: "#cbd5e1" }}><ExportOutlined /></a>
            </div>
          ))}
          {(!preview || preview.length === 0) && (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No pages found in this section" style={{ padding: 30 }} />
          )}
        </div>
      )}
    </div>
  );
}

// ─── per-page process visualisation (step 3) ─────────────────────────────────────

type StageState = "wait" | "process" | "finish" | "error";

const STAGE_STYLE: Record<StageState, { color: string; bg: string }> = {
  wait:    { color: "#94a3b8", bg: "#f1f5f9" },
  process: { color: "#4338ca", bg: "#eef2ff" },
  finish:  { color: "#15803d", bg: "#dcfce7" },
  error:   { color: "#b91c1c", bg: "#fee2e2" },
};

function StageChip({ label, state }: { label: string; state: StageState }) {
  const s = STAGE_STYLE[state];
  return (
    <span style={{
      display: "inline-flex", alignItems: "center", gap: 5, fontSize: 11, fontWeight: 600,
      color: s.color, background: s.bg, padding: "3px 10px", borderRadius: 999, whiteSpace: "nowrap",
    }}>
      {state === "process" && <Spin size="small" />}
      {state === "finish" && <CheckCircleOutlined />}
      {state === "error" && <CloseCircleOutlined />}
      {label}
    </span>
  );
}

function computeStages(t: ImproveTarget | undefined, p: ImprovePersist | undefined, phase?: string | null) {
  let heal: StageState = "wait";
  if (t) {
    if (t.status === "running") heal = "process";
    else if (t.status === "error") heal = "error";
    else heal = "finish";
  }
  let cat: StageState = "wait";
  if (p) cat = p.ok ? "finish" : "error";
  else if (heal === "finish" && phase === "persist") cat = "process";

  let val: StageState = "wait";
  if (p && p.ok) {
    if (p.verdict === "pass") val = "finish";
    else if (p.verdict === "issues_found" || p.verdict === "fail") val = "error";
    else if (p.cards > 0) val = "process";
    else val = "error";
  }

  // Overall status label + colour.
  let label = "Queued"; let color = "default";
  if (p && !p.ok) { label = "Catalogue failed"; color = "error"; }
  else if (p && p.ok && p.verdict === "pass") { label = "Clean"; color = "success"; }
  else if (p && p.ok && (p.verdict === "issues_found" || p.verdict === "fail")) { label = "Needs fix"; color = "warning"; }
  else if (p && p.ok && p.cards === 0) { label = "No cards"; color = "error"; }
  else if (p && p.ok) { label = "Validating"; color = "processing"; }
  else if (heal === "process") { label = "Healing"; color = "processing"; }
  else if (heal === "finish" && phase === "persist") { label = "Cataloguing"; color = "processing"; }
  else if (heal === "finish") { label = "Healed"; color = "default"; }
  else if (heal === "error") { label = "Heal error"; color = "error"; }

  return { heal, cat, val, label, color };
}

function PageProcessList({ job }: { job: ImproveJob }) {
  // Build the canonical page order from the selected targets in params (if
  // present) so pages appear in the order they'll be processed; fall back to
  // the targets the job has materialised so far.
  const paramTargets = (job.params?.targets as { url: string }[] | undefined);
  const urls = paramTargets?.length
    ? paramTargets.map((t) => t.url)
    : job.targets.map((t) => t.url);

  if (!urls.length) {
    return <div style={{ textAlign: "center", padding: 30 }}><Spin /> <Text type="secondary">selecting pages…</Text></div>;
  }

  return (
    <div style={{ background: "#fff", borderRadius: 10, border: "1px solid #e8ebf2", overflow: "hidden" }}>
      {urls.map((url, i) => {
        const t = job.targets.find((x) => x.url === url);
        const p = (job.persist || []).find((x) => x.url === url);
        const st = computeStages(t, p, job.phase);
        const reason = (p && !p.ok ? p.error : undefined) || t?.reason;
        return (
          <div
            key={url}
            style={{ borderTop: i === 0 ? "none" : "1px solid #f1f5f9", padding: "12px 14px" }}
          >
            <div style={{ display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap" }}>
              <span style={{ fontSize: 12, color: "#94a3b8", width: 22 }}>{i + 1}</span>
              <Text style={{ flex: 1, fontSize: 13, minWidth: 160 }} ellipsis={{ tooltip: url }}>
                {urlLabel(url)}
              </Text>
              <Space size={6} wrap>
                <StageChip label="Heal" state={st.heal} />
                <span style={{ color: "#cbd5e1" }}>›</span>
                <StageChip label="Catalogue" state={st.cat} />
                <span style={{ color: "#cbd5e1" }}>›</span>
                <StageChip label="Validate" state={st.val} />
              </Space>
              <Tag color={st.color} style={{ minWidth: 96, textAlign: "center" }}>{st.label}</Tag>
              {p?.run_id != null ? (
                <Link href={`/content/workspace/run?id=${p.run_id}`} style={{ fontSize: 12, color: "#6366f1", fontWeight: 600 }}>
                  Open <ExportOutlined style={{ fontSize: 10 }} />
                </Link>
              ) : (
                <a href={url} target="_blank" rel="noreferrer" style={{ color: "#cbd5e1" }}><ExportOutlined /></a>
              )}
            </div>
            {reason && (
              <div style={{ marginLeft: 34, marginTop: 6 }}>
                <Text type="danger" style={{ fontSize: 11.5, whiteSpace: "pre-wrap" }}>{reason}</Text>
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}

// ─── round / target detail (shared with manual mode) ─────────────────────────────

function RoundCard({ r }: { r: ImproveRound }) {
  const kept = r.no_collateral_damage;
  return (
    <Card
      size="small"
      style={{ marginBottom: 10, borderLeft: `3px solid ${kept ? "#52c41a" : "#ff4d4f"}` }}
      title={
        <Space size={10} wrap>
          <Text strong>Round {r.round}</Text>
          {kept
            ? <Tag color="success" icon={<CheckCircleOutlined />}>kept (no drift)</Tag>
            : <Tag color="error" icon={<CloseCircleOutlined />}>reverted (collateral damage)</Tag>}
          <span style={{ fontSize: 12, color: "#64748b" }}>target: {verdictTag(r.target_verdict)}</span>
          {r.cost_usd != null && <Text type="secondary" style={{ fontSize: 11 }}>${r.cost_usd.toFixed(3)}</Text>}
        </Space>
      }
    >
      <Space direction="vertical" size={8} style={{ width: "100%" }}>
        {r.assistant && (
          <Paragraph style={{ marginBottom: 0, fontSize: 12, color: "#334155", whiteSpace: "pre-wrap" }}>
            {r.assistant}
          </Paragraph>
        )}
        <Space size={16} wrap style={{ fontSize: 12 }}>
          <span>
            <BranchesOutlined style={{ color: "#94a3b8" }} />{" "}
            <Text type="secondary">min drift</Text>{" "}
            <Text strong style={{ color: r.min_drift_score >= 0.85 ? "#15803d" : "#b91c1c" }}>
              {r.min_drift_score.toFixed(3)}
            </Text>
          </span>
          {r.edited_files.length > 0 && (
            <span>
              <FileOutlined style={{ color: "#94a3b8" }} />{" "}
              {r.edited_files.map((f) => <Tag key={f} style={{ fontSize: 11 }}>{f.split("/").pop()}</Tag>)}
            </span>
          )}
        </Space>
        {r.regressed.length > 0 && (
          <Alert
            type="warning" showIcon
            message={`Regressed ${r.regressed.length} page(s)`}
            description={
              <ul style={{ margin: 0, paddingLeft: 18 }}>
                {r.regressed.map((u) => <li key={u} style={{ fontSize: 12 }}>{urlLabel(u)}</li>)}
              </ul>
            }
          />
        )}
      </Space>
    </Card>
  );
}

function TargetPanel({ t }: { t: ImproveTarget }) {
  const meta = TARGET_STATUS[t.status] || { label: t.status, color: "default" };
  // Pre-flight: before the agent ever runs, Heal catalogues the page then
  // validates it to decide whether there's anything to fix. Surface those two
  // steps explicitly so it's clear cataloguing + validation actually ran.
  const catalogued = t.baseline_cards != null;
  const validated = !!t.baseline_verdict;
  return (
    <Space direction="vertical" size={10} style={{ width: "100%" }}>
      <Space size={12} wrap>
        <Tag color={meta.color} style={{ fontWeight: 600 }}>{meta.label}</Tag>
        {t.cost_usd != null && t.cost_usd > 0 && (
          <Text type="secondary" style={{ fontSize: 12 }}>${t.cost_usd.toFixed(3)}</Text>
        )}
        {t.edited_files.length > 0 && (
          <Space size={4}>
            <FileOutlined style={{ color: "#52c41a" }} />
            {t.edited_files.map((f) => <Tag key={f} color="green" style={{ fontSize: 11 }}>{f.split("/").pop()}</Tag>)}
          </Space>
        )}
      </Space>
      {(catalogued || validated) && (
        <div style={{ background: "#f8fafc", border: "1px solid #eef2f7", borderRadius: 8, padding: "8px 12px" }}>
          <Space size={8} wrap style={{ fontSize: 12 }}>
            <Text type="secondary" style={{ fontSize: 11, textTransform: "uppercase", letterSpacing: 0.3 }}>Pre-flight</Text>
            <StageChip label={catalogued ? `Catalogued (${t.baseline_cards} card${t.baseline_cards === 1 ? "" : "s"})` : "Catalogue"} state={catalogued ? "finish" : (t.status === "running" ? "process" : "wait")} />
            <span style={{ color: "#cbd5e1" }}>›</span>
            <StageChip label="Validated" state={validated ? (t.baseline_verdict === "pass" ? "finish" : "error") : (catalogued ? "process" : "wait")} />
            {validated && <span style={{ color: "#64748b" }}>verdict {verdictTag(t.baseline_verdict)}</span>}
          </Space>
          {t.baseline_summary && (
            <Paragraph type="secondary" style={{ marginBottom: 0, marginTop: 6, fontSize: 11.5, whiteSpace: "pre-wrap" }}>
              {t.baseline_summary}
            </Paragraph>
          )}
        </div>
      )}
      {t.reason && <Alert type="error" showIcon message={t.reason} />}
      {t.status === "already_clean" && (
        <Alert type="info" showIcon message="The HTML validator considered this page already clean — no fix attempted." />
      )}
      {t.rounds.length === 0 && t.status === "running" && (
        <div style={{ padding: 20, textAlign: "center" }}><Spin size="small" /> <Text type="secondary">diagnosing…</Text></div>
      )}
      {t.rounds.map((r) => <RoundCard key={r.round} r={r} />)}
    </Space>
  );
}

const KIND_TICK: Record<string, { color: string }> = {
  campaign_start:      { color: "blue" },
  section_selected:    { color: "blue" },
  target_start:        { color: "blue" },
  baseline_run:        { color: "gray" },
  baseline_validation: { color: "gray" },
  round_start:         { color: "blue" },
  round_result:        { color: "green" },
  round_reverted:      { color: "red" },
  round_no_edit:       { color: "gray" },
  target_done:         { color: "green" },
  persist_start:       { color: "blue" },
  persist_done:        { color: "green" },
  campaign_error:      { color: "red" },
};

function EventLine(e: Record<string, unknown>): string {
  const kind = e.kind as string;
  switch (kind) {
    case "campaign_start": return `Campaign started — ${e.n_targets} target(s), ${e.n_sample} drift sample, ${e.n_goldens} goldens`;
    case "section_selected": return `Section selected — ${e.n_targets} target(s), ${e.n_sample} drift sample`;
    case "target_start": return `Target: ${urlLabel(String(e.url))}`;
    case "baseline_run": return `Baseline extraction over ${e.n_pages} page(s)`;
    case "baseline_validation": return `Baseline verdict: ${e.verdict} — ${String(e.summary || "").slice(0, 120)}`;
    case "round_start": return `Round ${e.round} — agent diagnosing`;
    case "agent.assistant_text": return `Agent: ${String(e.text || "").slice(0, 140)}`;
    case "agent.tool_use": return `Agent tool: ${e.name}${e.file_path ? ` (${String(e.file_path).split("/").pop()})` : ""}`;
    case "round_result": return `Round ${e.round} result — target ${e.target_verdict}, ${e.no_collateral_damage ? "no drift" : "DRIFT"}`;
    case "round_reverted": return `Round ${e.round} reverted — regressed ${(e.regressed as string[])?.length ?? 0}`;
    case "round_no_edit": return `Round ${e.round} — agent made no edit; stopping`;
    case "target_done": return `Target done: ${e.status}`;
    case "persist_start": return `Cataloguing ${urlLabel(String(e.url))}…`;
    case "persist_done": return `Catalogued ${urlLabel(String(e.url))} — ${e.cards} card(s), verdict ${e.verdict ?? "—"}`;
    case "campaign_error": return `Error: ${e.error}`;
    default: return kind;
  }
}

const PHASE_STEPS = ["select", "heal", "persist", "done"];
function phaseIndex(phase?: string | null): number {
  const i = PHASE_STEPS.indexOf(phase || "");
  return i < 0 ? 0 : i;
}

function ManualPersistTable({ rows }: { rows: ImprovePersist[] }) {
  const columns: ColumnsType<ImprovePersist> = [
    { title: "Page", dataIndex: "url", key: "url", render: (url: string) => <Text style={{ fontSize: 13 }}>{urlLabel(url)}</Text> },
    { title: "Cards", dataIndex: "cards", key: "cards", width: 70, align: "center" },
    { title: "Verdict", key: "verdict", width: 120, render: (_: unknown, r: ImprovePersist) => r.ok ? verdictTag(r.verdict || undefined) : <Tag color="error">failed</Tag> },
  ];
  return <Table dataSource={rows.map((r, i) => ({ ...r, _k: i }))} rowKey="_k" columns={columns} size="small" pagination={false} />;
}

// ─── main ────────────────────────────────────────────────────────────────────────

function ImproveInner() {
  const { message } = App.useApp();
  const sp = useSearchParams();

  const qpVert = sp.get("v") || "";
  const qpPt = sp.get("pt") || "";
  const qpRegion = (sp.get("region") as Region) || "us";
  const qpOnlyStatus = sp.get("only_status") || null;
  const hasSectionQp = Boolean(qpVert || qpPt);
  const initialMode = sp.get("mode") === "manual" ? "manual"
    : (hasSectionQp || !sp.get("urls")) ? "section" : "manual";

  const [mode, setMode] = React.useState<"section" | "manual">(initialMode);

  // Manual mode.
  const [targetsText, setTargetsText] = React.useState(sp.get("urls")?.split(",").join("\n") || "");

  // Section mode wizard.
  const [region, setRegion] = React.useState<Region>(qpRegion);
  const [sections, setSections] = React.useState<SectionCard[]>([]);
  const [sectionsLoading, setSectionsLoading] = React.useState(false);
  const [selected, setSelected] = React.useState<SectionCard | null>(null);
  const [count, setCount] = React.useState<number>(Number(sp.get("count")) || 10);
  // null = heal worst-status pages first; "needs_fix" = only validated-with-issues.
  const [onlyStatus, setOnlyStatus] = React.useState<string | null>(qpOnlyStatus);
  const [preview, setPreview] = React.useState<SectionPreviewPage[] | null>(null);
  const [previewLoading, setPreviewLoading] = React.useState(false);

  const [job, setJob] = React.useState<ImproveJob | null>(null);
  const [jobId, setJobId] = React.useState<string | null>(sp.get("job"));
  const [launching, setLaunching] = React.useState(false);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);
  const autostartedRef = React.useRef(false);

  // Load the section list.
  React.useEffect(() => {
    let mounted = true;
    setSectionsLoading(true);
    axios.get(`${getWBase()}/sections`, { params: { region } })
      .then((r) => {
        if (!mounted) return;
        const list: SectionCard[] = r.data?.sections || r.data || [];
        setSections(list);
        if (hasSectionQp && !selected) {
          const match = list.find((s) => (s.vertical || "") === qpVert && (s.page_type || "") === qpPt);
          if (match) setSelected(match);
        }
      })
      .catch(() => { if (mounted) setSections([]); })
      .finally(() => { if (mounted) setSectionsLoading(false); });
    return () => { mounted = false; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [region]);

  // Fetch the preview when a section is selected / count changes (review step).
  React.useEffect(() => {
    if (!selected || jobId) return;
    let mounted = true;
    setPreviewLoading(true);
    axios.get(`${getIBase()}/section-preview`, {
      params: {
        vertical: selected.vertical, page_type: selected.page_type, region,
        target_count: count, ...(onlyStatus ? { only_status: onlyStatus } : {}),
      },
    })
      .then((r) => { if (mounted) setPreview(r.data?.pages || []); })
      .catch(() => { if (mounted) setPreview([]); })
      .finally(() => { if (mounted) setPreviewLoading(false); });
    return () => { mounted = false; };
  }, [selected, count, region, jobId, onlyStatus]);

  const load = React.useCallback(async (id: string) => {
    try {
      const r = await axios.get(`${getIBase()}/campaign/${id}`);
      setJob(r.data);
      return r.data as ImproveJob;
    } catch { return null; }
  }, []);

  React.useEffect(() => {
    if (!jobId) return;
    load(jobId);
    const active = !job || job.status === "pending" || job.status === "running";
    if (active && !pollRef.current) {
      pollRef.current = setInterval(async () => {
        const j = await load(jobId);
        if (j && j.status !== "pending" && j.status !== "running" && pollRef.current) {
          clearInterval(pollRef.current); pollRef.current = null;
        }
      }, 3000);
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jobId]);

  const launchSection = React.useCallback(async (sec: SectionCard, n: number) => {
    setLaunching(true);
    try {
      const r = await axios.post(`${getIBase()}/section-campaign`, {
        vertical: sec.vertical, page_type: sec.page_type, region, target_count: n, max_rounds: 3,
        ...(onlyStatus ? { only_status: onlyStatus } : {}),
      });
      setJobId(r.data.job_id);
      setJob(null);
      message.success(`Auto-heal launched for ${r.data.section} — up to ${r.data.target_count} pages`);
    } catch {
      message.error("Failed to launch section auto-heal");
    } finally {
      setLaunching(false);
    }
  }, [region, message, onlyStatus]);

  // Deep-link autostart (from the section page's "Auto-heal section" button).
  React.useEffect(() => {
    if (autostartedRef.current) return;
    if (sp.get("autostart") !== "1") return;
    if (jobId) { autostartedRef.current = true; return; }
    if (mode === "section" && selected) {
      autostartedRef.current = true;
      launchSection(selected, count);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selected, mode, jobId, launchSection]);

  const launchManual = async () => {
    const urls = targetsText.split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    if (!urls.length) { message.warning("Enter at least one target URL"); return; }
    setLaunching(true);
    try {
      const r = await axios.post(`${getIBase()}/campaign`, { target_urls: urls, max_rounds: 3 });
      setJobId(r.data.job_id);
      setJob(null);
      message.success(`Campaign launched — ${r.data.n_targets} target(s), drift sample of ${r.data.sample_urls.length}`);
    } catch {
      message.error("Failed to launch campaign");
    } finally {
      setLaunching(false);
    }
  };

  const stop = async () => {
    if (!jobId) return;
    try {
      await axios.post(`${getIBase()}/campaign/${jobId}/stop`);
      message.info("Stop requested — finishing the current step");
    } catch { message.error("Failed to stop"); }
  };

  const reset = () => {
    if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; }
    setJobId(null); setJob(null); setSelected(null); setPreview(null);
    autostartedRef.current = true; // don't re-autostart after a manual reset
  };

  const result = job?.result;
  const active = job?.status === "pending" || job?.status === "running";
  const isSectionJob = job?.params?.kind === "section" || result?.kind === "section" || job?.phase != null;
  const persist = job?.persist || [];

  // Which wizard step we're on (section mode only).
  const wizardStep = jobId ? 2 : selected ? 1 : 0;

  return (
    <div>
      <Link href="/content/workspace" style={{ fontSize: 12, color: "#6366f1", textDecoration: "none" }}>
        ← All sections
      </Link>

      <div style={{ margin: "10px 0 18px" }}>
        <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>
          <RobotOutlined style={{ color: "#4338ca", marginRight: 10 }} />
          Self-improvement
        </h1>
        <Paragraph type="secondary" style={{ marginTop: 6, marginBottom: 0, fontSize: 13, maxWidth: 760 }}>
          Pick a section and the Claude Agent SDK auto-selects pages, heals the extractor until each
          validates clean, then catalogues + validates every page into the workspace. It keeps an
          edit only when no unrelated page regresses. Nothing is committed and no goldens are frozen —
          you do the final approve / freeze.
        </Paragraph>
      </div>

      <Segmented
        value={mode}
        onChange={(v) => setMode(v as "section" | "manual")}
        disabled={active}
        style={{ marginBottom: 18 }}
        options={[
          { label: "Auto-heal a section", value: "section", icon: <AppstoreOutlined /> },
          { label: "Manual URLs", value: "manual", icon: <FileOutlined /> },
        ]}
      />

      {/* ─── SECTION MODE: wizard ─────────────────────────────────────────── */}
      {mode === "section" && (
        <div>
          <Card size="small" style={{ marginBottom: 18, border: "1px solid #e8ebf2" }}>
            <Steps
              size="small"
              current={wizardStep}
              items={[
                { title: "Choose section" },
                { title: "Review pages" },
                { title: "Heal & catalogue" },
              ]}
            />
          </Card>

          {wizardStep === 0 && (
            <SectionPicker
              region={region} setRegion={setRegion}
              sections={sections} loading={sectionsLoading}
              onPick={(s) => { setSelected(s); setPreview(null); }}
            />
          )}

          {wizardStep === 1 && selected && (
            <ReviewStep
              section={selected} count={count} setCount={setCount}
              onlyStatus={onlyStatus} setOnlyStatus={setOnlyStatus}
              preview={preview} loading={previewLoading} launching={launching}
              onBack={() => { setSelected(null); setPreview(null); }}
              onStart={() => launchSection(selected, count)}
            />
          )}
        </div>
      )}

      {/* ─── MANUAL MODE ──────────────────────────────────────────────────── */}
      {mode === "manual" && !jobId && (
        <Card size="small" style={{ marginBottom: 20, border: "1px solid #e8ebf2" }}>
          <Space direction="vertical" size={10} style={{ width: "100%" }}>
            <Text strong style={{ fontSize: 13 }}>Target pages (one URL per line)</Text>
            <Input.TextArea
              value={targetsText}
              onChange={(e) => setTargetsText(e.target.value)}
              placeholder="https://www.forbes.com/advisor/…"
              autoSize={{ minRows: 3, maxRows: 8 }}
              disabled={active}
            />
            <Button type="primary" icon={<ThunderboltOutlined />} loading={launching} disabled={active} onClick={launchManual}>
              Launch campaign
            </Button>
            <Text type="secondary" style={{ fontSize: 11 }}>
              A drift sample of unrelated pages is auto-selected from recent runs.
            </Text>
          </Space>
        </Card>
      )}

      {/* ─── JOB STATE (both modes, step 3) ───────────────────────────────── */}
      {jobId && (
        <div style={{ marginTop: mode === "section" ? 18 : 0 }}>
          <Space size={16} wrap style={{ marginBottom: 16 }} align="center">
            {job && jobStatusTag(job.status)}
            <Text type="secondary" style={{ fontSize: 12 }}>job {jobId}</Text>
            {active && <Spin size="small" />}
            {active && (
              <Button danger size="small" icon={<StopOutlined />} onClick={stop} disabled={job?.stop_requested}>
                {job?.stop_requested ? "Stopping…" : "Stop"}
              </Button>
            )}
            <Button size="small" icon={<ReloadOutlined />} onClick={() => load(jobId)}>Refresh</Button>
            {!active && (
              <Button size="small" onClick={reset}>
                {mode === "section" ? "Heal another section" : "New campaign"}
              </Button>
            )}
          </Space>

          {job?.error && <Alert type="error" showIcon message={job.error} style={{ marginBottom: 16 }} />}

          {isSectionJob && (
            <Card size="small" style={{ marginBottom: 20, border: "1px solid #e8ebf2" }}>
              <Steps
                size="small"
                current={phaseIndex(job?.phase)}
                status={job?.status === "error" ? "error" : undefined}
                items={[
                  { title: "Select", description: "pick pages" },
                  { title: "Heal", description: "diagnose + edit" },
                  { title: "Catalogue", description: "extract + validate" },
                  { title: "Done", description: "review" },
                ]}
              />
            </Card>
          )}

          {result && (
            <Card size="small" style={{ marginBottom: 20, background: "#f8fafc", border: "1px solid #e8ebf2" }}>
              <Space size={40} wrap>
                <Statistic title="Targets" value={result.n_targets} />
                <Statistic title="Healed" value={result.n_fixed}
                  valueStyle={{ color: result.n_fixed > 0 ? "#15803d" : undefined }}
                  prefix={<SafetyCertificateOutlined />} />
                {isSectionJob && (
                  <>
                    <Statistic title="Catalogued" value={result.n_catalogued ?? 0} prefix={<AppstoreOutlined />} />
                    <Statistic title="Clean" value={result.n_clean ?? 0}
                      valueStyle={{ color: (result.n_clean ?? 0) > 0 ? "#15803d" : undefined }}
                      prefix={<CheckCircleOutlined />} />
                  </>
                )}
                <Statistic title="Files changed" value={result.edited_files.length} prefix={<FileOutlined />} />
                <Statistic title="Cost" value={result.total_cost_usd} precision={3} prefix="$" />
              </Space>
              {result.edited_files.length > 0 && (
                <div style={{ marginTop: 12 }}>
                  <Text type="secondary" style={{ fontSize: 12, marginRight: 8 }}>Edited:</Text>
                  {result.edited_files.map((f) => <Tag key={f} color="green">{f}</Tag>)}
                </div>
              )}
              {result.note && (
                <div style={{ marginTop: 12 }}>
                  <Text type="warning" style={{ fontSize: 12.5 }}>{result.note}</Text>
                </div>
              )}
            </Card>
          )}

          {/* Section mode: the headline per-page process visualisation */}
          {isSectionJob && job && (
            <div style={{ marginBottom: 20 }}>
              <Text strong style={{ fontSize: 14, color: "#1e1b4b", display: "block", marginBottom: 8 }}>
                Pages
              </Text>
              <PageProcessList job={job} />
              <Text type="secondary" style={{ fontSize: 11, display: "block", marginTop: 6 }}>
                Open each clean run to approve it or freeze it as a golden.
              </Text>
            </div>
          )}

          {/* Per-target diagnostics (collapsed by default for section mode) */}
          {(job?.targets?.length ?? 0) > 0 ? (
            <Collapse
              defaultActiveKey={isSectionJob ? [] : job?.targets.map((_, i) => String(i))}
              items={(job?.targets || []).map((t, i) => ({
                key: String(i),
                label: (
                  <Space size={10} wrap>
                    <Badge status={
                      t.status === "fixed" ? "success" :
                      t.status === "error" ? "error" :
                      t.status === "running" ? "processing" : "default"
                    } />
                    <Text strong>{urlLabel(t.url)}</Text>
                    <Tag color={(TARGET_STATUS[t.status] || {}).color}>{(TARGET_STATUS[t.status] || {}).label || t.status}</Tag>
                  </Space>
                ),
                children: <TargetPanel t={t} />,
              }))}
            />
          ) : active && !isSectionJob ? (
            <div style={{ textAlign: "center", padding: 40 }}><Spin /></div>
          ) : null}

          {/* Manual mode: simple persist table if present */}
          {!isSectionJob && persist.length > 0 && (
            <div style={{ marginTop: 16 }}>
              <Text strong style={{ fontSize: 13 }}>Catalogued ({persist.length})</Text>
              <ManualPersistTable rows={persist} />
            </div>
          )}

          {(job?.events?.length ?? 0) > 0 && (
            <Collapse style={{ marginTop: 20 }} items={[{
              key: "events",
              label: <Space><WarningOutlined /> Event log ({job?.events.length})</Space>,
              children: (
                <Timeline
                  items={(job?.events || []).slice(-80).map((e) => ({
                    color: (KIND_TICK[e.kind] || { color: "gray" }).color,
                    children: <Text style={{ fontSize: 12 }}>{EventLine(e)}</Text>,
                  }))}
                />
              ),
            }]} />
          )}
        </div>
      )}
    </div>
  );
}

export default function ImprovePage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <ImproveInner />
    </Suspense>
  );
}
