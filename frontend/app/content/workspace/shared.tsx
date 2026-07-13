"use client";

import React from "react";
import { Tag, Tooltip, Table, Empty, Space, Typography, Collapse, Alert } from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  CheckCircleOutlined, CloseCircleOutlined, WarningOutlined,
  EyeOutlined, FileSearchOutlined, StarFilled,
} from "@ant-design/icons";

const { Text, Paragraph } = Typography;

import { getApiBase } from "@/src/lib/api";

export { getApiBase };

export function getCBase(): string {
  return `${getApiBase()}/content-api`;
}

export function getWBase(): string {
  return `${getApiBase()}/workspace-api`;
}

export function getRBase(): string {
  return `${getApiBase()}/regression-api`;
}

export function getIBase(): string {
  return `${getApiBase()}/improve-api`;
}

export function getInvBase(): string {
  return `${getApiBase()}/inventory-api`;
}

// ─── status model (mirrors routes_workspace.STATUS_ORDER) ───────────────────────

export type PageStatus =
  | "perfect" | "approved" | "validated_clean" | "needs_fix"
  | "validating" | "catalogued" | "no_products" | "failed" | "untried";

export const STATUS_META: Record<PageStatus, { label: string; color: string; bg: string; desc: string }> = {
  perfect:         { label: "Perfect",   color: "#15803d", bg: "#dcfce7", desc: "Frozen as a golden — this run is the section's approved ground truth." },
  approved:        { label: "Approved",  color: "#0f766e", bg: "#ccfbf1", desc: "A human reviewed the run and marked it pass." },
  validated_clean: { label: "Clean",     color: "#1d4ed8", bg: "#dbeafe", desc: "The dual checker (vision + HTML) ran and returned PASS — no issues found. Not yet human-approved or frozen." },
  needs_fix:       { label: "Needs fix", color: "#b91c1c", bg: "#fee2e2", desc: "Validation found issues (verdict fail/issues_found) or a human marked it needs-work." },
  validating:      { label: "Validating", color: "#b45309", bg: "#fef3c7", desc: "Dual validation is queued or running right now." },
  catalogued:      { label: "Catalogued", color: "#475569", bg: "#e2e8f0", desc: "Extraction produced cards, but it hasn't been validated yet." },
  no_products:     { label: "No Products", color: "#7c5e10", bg: "#fdf6e3", desc: "The page fetched fine but has no products or CTAs to catalogue. A real outcome, not a to-do or an error." },
  failed:          { label: "Failed",    color: "#9f1239", bg: "#ffe4e6", desc: "The most recent extraction attempt errored (unreachable, redirect, 404 or timeout). See the reason on the chip." },
  untried:         { label: "Untried",   color: "#64748b", bg: "#f1f5f9", desc: "This page has never been catalogued." },
};

export const STATUS_ORDER: PageStatus[] = [
  "perfect", "approved", "validated_clean", "needs_fix",
  "validating", "catalogued", "no_products", "failed", "untried",
];

export type PageFailure = {
  kind: string;
  label: string;
  http_status: number | null;
  detail: string;
};

export function StatusChip({ status, failure }: { status: PageStatus; failure?: PageFailure | null }) {
  const m = STATUS_META[status] || STATUS_META.untried;
  // When failed, show the specific reason (e.g. "404 Not found") on the chip,
  // with the full explanation on hover. Otherwise show the status label + its
  // meaning on hover.
  const isFail = status === "failed" && failure;
  const text = isFail ? failure!.label : m.label;
  const tip = isFail
    ? failure!.detail
    : m.desc;
  const chip = (
    <span
      style={{
        display: "inline-flex", alignItems: "center", gap: 4,
        fontSize: 11, fontWeight: 600, color: m.color, background: m.bg,
        padding: "2px 9px", borderRadius: 999, whiteSpace: "nowrap", cursor: "help",
      }}
    >
      {status === "perfect" && <StarFilled style={{ fontSize: 10 }} />}
      {text}
    </span>
  );
  return <Tooltip title={tip}>{chip}</Tooltip>;
}

// ─── status groups (the workflow stages the user catalogues against) ─────────────
// The 8 fine-grained statuses collapse into 6 stages that map to the human's loop:
// catalogue → validate → fix → approve → freeze. Used for the fill bar, the filter
// chips, and the labelled progress readout — ONE palette across all three so the
// bar and the legend can never disagree.
//
// Palette is a left-to-right progression: pale "remaining" grey → in-progress
// blues → "done" green, with a single amber as the off-path "needs fix" warning.
export type StatusGroupKey =
  | "todo" | "catalogued" | "needs_fix" | "clean" | "approved" | "perfect" | "no_products";

export const STATUS_GROUPS: { key: StatusGroupKey; label: string; statuses: PageStatus[]; color: string }[] = [
  { key: "todo",        label: "To do",       statuses: ["untried", "failed"],        color: "#d8dee9" },
  { key: "catalogued",  label: "Catalogued",  statuses: ["catalogued", "validating"], color: "#8ea2c6" },
  { key: "needs_fix",   label: "Needs fix",   statuses: ["needs_fix"],                color: "#f0a13a" },
  { key: "clean",       label: "Clean",       statuses: ["validated_clean"],          color: "#5b8def" },
  { key: "approved",    label: "Approved",    statuses: ["approved"],                 color: "#2bb3a3" },
  { key: "perfect",     label: "Perfect",     statuses: ["perfect"],                  color: "#27ae60" },
  // A resolved, non-actionable outcome — kept out of "To do" on purpose.
  { key: "no_products", label: "No products", statuses: ["no_products"],              color: "#d6c98a" },
];

export function statusGroupOf(s: PageStatus): StatusGroupKey | undefined {
  return STATUS_GROUPS.find((g) => g.statuses.includes(s))?.key;
}

export function groupCounts(counts: Record<string, number>): Record<StatusGroupKey, number> {
  const out: Record<StatusGroupKey, number> = {
    todo: 0, catalogued: 0, needs_fix: 0, clean: 0, approved: 0, perfect: 0, no_products: 0,
  };
  for (const g of STATUS_GROUPS) for (const s of g.statuses) out[g.key] += counts[s] || 0;
  return out;
}

// A thin stacked bar summarising a section's progress — drawn from the SAME 6
// groups (and colours) as the legend, so the bar and the counts always agree.
// Segment order follows the workflow (to-do first), with "needs fix" pulled to
// the end so the warning amber reads clearly rather than hiding mid-bar.
const BAR_ORDER: StatusGroupKey[] = ["todo", "catalogued", "clean", "approved", "perfect", "no_products", "needs_fix"];

export function StatusBar({ counts, total }: { counts: Record<string, number>; total: number }) {
  if (!total) return <div style={{ height: 8, borderRadius: 999, background: "#eef1f6" }} />;
  const g = groupCounts(counts);
  const byKey = Object.fromEntries(STATUS_GROUPS.map((x) => [x.key, x]));
  return (
    <div style={{ display: "flex", height: 8, borderRadius: 999, overflow: "hidden", background: "#eef1f6" }}>
      {BAR_ORDER.map((k) => {
        const n = g[k];
        if (!n) return null;
        const grp = byKey[k];
        return (
          <Tooltip key={k} title={`${grp.label}: ${n}`}>
            <div style={{ width: `${(n / total) * 100}%`, background: grp.color }} />
          </Tooltip>
        );
      })}
    </div>
  );
}

// The visual fill bar PLUS a labelled count legend, so the distribution is
// actually readable (the bare bar alone is a wall of grey when most are untried).
export function StatusFunnel({ counts, total, compact }: { counts: Record<string, number>; total: number; compact?: boolean }) {
  const g = groupCounts(counts);
  return (
    <div>
      <StatusBar counts={counts} total={total} />
      <div style={{ display: "flex", flexWrap: "wrap", gap: compact ? 10 : 16, marginTop: 9 }}>
        {STATUS_GROUPS.map((grp) => (
          <span key={grp.key} style={{ display: "inline-flex", alignItems: "center", gap: 5, fontSize: compact ? 11 : 12, color: g[grp.key] ? "#334155" : "#cbd5e1" }}>
            <span style={{ width: 9, height: 9, borderRadius: 3, background: grp.color, display: "inline-block", flexShrink: 0, opacity: g[grp.key] ? 1 : 0.45 }} />
            <span style={{ fontWeight: 600 }}>{grp.label}</span>
            <span style={{ color: g[grp.key] ? "#64748b" : "#cbd5e1", fontWeight: 700 }}>{g[grp.key]}</span>
          </span>
        ))}
      </div>
    </div>
  );
}

// ─── types ──────────────────────────────────────────────────────────────────────

export type Process = { section_slug: string; prompt_route: string; base_only: boolean };

export type SectionCard = {
  key: string;
  vertical: string | null;
  page_type: string | null;
  label: string;
  process: Process;
  target: number;
  total_pages: number;
  goldens: number;
  progress: number;
  status_counts: Record<string, number>;
};

export type ValidationSummary = {
  present: boolean;
  mode?: string;
  status?: string;
  verdict?: string;
  agreed?: number | null;
  total?: number | null;
};

export type PageRow = {
  page_id: string;
  url: string;
  vertical: string | null;
  page_type: string | null;
  primary_category: string | null;
  run_id: number | null;
  latest_run_id: number | null;
  run_at: string | null;
  cards_returned: number;
  human_review_status: string | null;
  validation: ValidationSummary;
  is_golden: boolean;
  status: PageStatus;
  failure: PageFailure | null;
};

// Full dual-validation payload (mirror of dual_validate.py) for the drawer.
export type MergedIssue = {
  kind: "missing" | "extra" | "field";
  card_index: number | null;
  widget_type: string | null;
  field: string | null;
  expected: string | null;
  got: string | null;
  detail: string;
  evidence: string;
  severity: "critical" | "moderate" | "minor";
  gating?: boolean;
  sources: ("screenshot" | "html")[];
  agreed: boolean;
  confidence: number;
};

export type RawReport = {
  verdict?: string;
  summary?: string;
  error?: string;
  missing_widgets?: { type?: string; description?: string; dom_evidence?: string; approximate_location?: string }[];
  extra_cards?: { card_index?: number; issue?: string }[];
  field_issues?: { card_index?: number; field?: string; expected?: unknown; got?: unknown; evidence?: string }[];
};

export type DualValidation = {
  status?: string;
  mode?: string;
  verdict?: "pass" | "issues_found" | "fail";
  issues?: MergedIssue[];
  counts?: { agreed: number; screenshot_only: number; html_only: number; total: number; critical?: number; moderate?: number; minor?: number; gating?: number };
  sources?: { screenshot?: RawReport; html?: RawReport };
  model?: string;
  duration_ms?: number;
  error?: string;
};

export type RunFull = {
  id: number;
  url: string;
  cards: Record<string, unknown>[];
  cards_returned: number;
  validation: DualValidation | null;
  human_review_status: string | null;
};

// ─── self-improvement campaign (mirrors app/ai/improve/supervisor.py) ────────────

export type ImproveRound = {
  round: number;
  edited_files: string[];
  assistant: string;
  target_verdict: string;
  no_collateral_damage: boolean;
  regressed: string[];
  min_drift_score: number;
  cost_usd: number | null;
};

export type ImproveTarget = {
  url: string;
  status: string;            // running | fixed | already_clean | max_rounds | no_edit | stopped | error
  baseline_verdict?: string;
  baseline_summary?: string;
  baseline_cards?: number;
  reason?: string;
  edited_files: string[];
  cost_usd: number | null;
  rounds: ImproveRound[];
};

export type ImproveEvent = {
  ts: number;
  kind: string;
  [k: string]: unknown;
};

export type SectionPreviewPage = {
  url: string;
  page_type: string | null;
  vertical: string | null;
  status: PageStatus;
  is_golden: boolean;
  run_id: number | null;
  cards_returned: number;
};

export type ImprovePersist = {
  url: string;
  run_id: number | null;
  ok: boolean;
  cards: number;
  verdict: string | null;     // pass | issues_found | fail | null
  error?: string;
};

export type ImproveResult = {
  kind?: string;              // "campaign" | "section"
  section?: string;
  n_targets: number;
  n_fixed: number;
  fixed_urls?: string[];
  // section-campaign extras
  n_catalogued?: number;
  n_clean?: number;
  clean_urls?: string[];
  note?: string;             // e.g. "no pages have archived HTML in S3"
  edited_files: string[];
  total_cost_usd: number;
};

export type ImproveJob = {
  job_id: string;
  status: string;            // pending | running | done | stopped | error
  created_at: string;
  params: Record<string, unknown>;
  targets: ImproveTarget[];
  result: ImproveResult | null;
  error?: string;
  stop_requested: boolean;
  phase?: string | null;     // section campaign: select | heal | persist | done
  persist?: ImprovePersist[];
  events: ImproveEvent[];
};

// ─── helpers ────────────────────────────────────────────────────────────────────

export function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.pathname.replace(/\/$/, "") || u.hostname;
  } catch { return url; }
}

export function fmtVal(v: unknown): string {
  if (v === null || v === undefined || v === "") return "∅";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

export function verdictTag(verdict?: string) {
  switch (verdict) {
    case "pass":
      return <Tag icon={<CheckCircleOutlined />} color="success" style={{ fontWeight: 700 }}>PASS</Tag>;
    case "fail":
      return <Tag icon={<CloseCircleOutlined />} color="error" style={{ fontWeight: 700 }}>FAIL</Tag>;
    case "issues_found":
      return <Tag icon={<WarningOutlined />} color="warning" style={{ fontWeight: 700 }}>ISSUES</Tag>;
    default:
      return <Tag>{verdict || "—"}</Tag>;
  }
}

// ─── validation review (used in the page drawer) ────────────────────────────────

const KIND_COLOR: Record<string, string> = { missing: "volcano", extra: "magenta", field: "blue" };
const SEV_COLOR: Record<string, string> = { critical: "red", moderate: "gold", minor: "default" };
const SEV_RANK: Record<string, number> = { critical: 0, moderate: 1, minor: 2 };

function SourceChips({ sources }: { sources: ("screenshot" | "html")[] }) {
  return (
    <Space size={4} wrap>
      {sources.includes("screenshot") && (
        <Tooltip title="Flagged by the screenshot (vision) checker">
          <Tag icon={<EyeOutlined />} color="purple" style={{ marginInlineEnd: 0 }}>vision</Tag>
        </Tooltip>
      )}
      {sources.includes("html") && (
        <Tooltip title="Flagged by the HTML (DOM) checker">
          <Tag icon={<FileSearchOutlined />} color="geekblue" style={{ marginInlineEnd: 0 }}>html</Tag>
        </Tooltip>
      )}
    </Space>
  );
}

function RawReportPanel({ report }: { report?: RawReport }) {
  if (!report) return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No report" />;
  if (report.error) return <Alert type="error" showIcon message="Checker failed" description={report.error} />;
  const none = !report.missing_widgets?.length && !report.extra_cards?.length && !report.field_issues?.length;
  return (
    <Space direction="vertical" size={8} style={{ width: "100%" }}>
      <Space size={8} wrap>{verdictTag(report.verdict)}</Space>
      {report.summary && <Paragraph style={{ marginBottom: 0, color: "#475569", fontSize: 12 }}>{report.summary}</Paragraph>}
      {!!report.missing_widgets?.length && (
        <div><Text strong style={{ fontSize: 12 }}>Missing ({report.missing_widgets.length})</Text>
          <ul style={{ margin: "2px 0 0", paddingLeft: 18 }}>
            {report.missing_widgets.map((m, i) => (
              <li key={i} style={{ fontSize: 12, color: "#475569" }}>
                <Tag color="volcano" style={{ marginInlineEnd: 6 }}>{m.type || "?"}</Tag>{m.description}
              </li>
            ))}
          </ul>
        </div>
      )}
      {!!report.field_issues?.length && (
        <div><Text strong style={{ fontSize: 12 }}>Field issues ({report.field_issues.length})</Text>
          <ul style={{ margin: "2px 0 0", paddingLeft: 18 }}>
            {report.field_issues.map((f, i) => (
              <li key={i} style={{ fontSize: 12, color: "#475569" }}>
                <Tag color="blue" style={{ marginInlineEnd: 6 }}>#{f.card_index} · {f.field}</Tag>
                <Text code>{fmtVal(f.expected)}</Text> → <Text code>{fmtVal(f.got)}</Text>
              </li>
            ))}
          </ul>
        </div>
      )}
      {none && <Text type="secondary" style={{ fontSize: 12 }}>No issues from this checker.</Text>}
    </Space>
  );
}

export function ValidationReview({ validation }: { validation: DualValidation | null }) {
  if (!validation) {
    return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="Not validated yet" />;
  }
  const st = validation.status;
  if (st === "queued" || st === "running") {
    return <Alert type="info" showIcon message="Validation in progress…" />;
  }
  if (st === "failed") {
    return <Alert type="error" showIcon message="Validation failed" description={validation.error} />;
  }
  if (validation.mode !== "dual") {
    return <Alert type="info" showIcon message="Validated with the single (screenshot-only) checker. Run dual validation for a cross-check." />;
  }
  const c = validation.counts;
  const issues = validation.issues || [];
  const columns: ColumnsType<MergedIssue> = [
    { title: "Severity", dataIndex: "severity", key: "severity", width: 96,
      defaultSortOrder: "ascend",
      sorter: (a: MergedIssue, b: MergedIssue) => (SEV_RANK[a.severity] ?? 3) - (SEV_RANK[b.severity] ?? 3),
      render: (s: string) => <Tag color={SEV_COLOR[s] || "default"} style={{ fontWeight: 600 }}>{s || "—"}</Tag> },
    { title: "Kind", dataIndex: "kind", key: "kind", width: 80,
      render: (k: string) => <Tag color={KIND_COLOR[k]}>{k}</Tag> },
    { title: "Target", key: "target", width: 130, render: (_: unknown, r: MergedIssue) => (
      <Space size={4} wrap>
        {r.card_index != null && <Tag>#{r.card_index}</Tag>}
        {r.widget_type && <Tag>{r.widget_type}</Tag>}
        {r.field && <Text code style={{ fontSize: 11 }}>{r.field}</Text>}
      </Space>
    ) },
    { title: "Detail", key: "detail", render: (_: unknown, r: MergedIssue) => {
      if (r.kind === "field" && (r.expected != null || r.got != null)) {
        return <span style={{ fontSize: 12, wordBreak: "break-word" }}><Text code>{fmtVal(r.expected)}</Text> → <Text code>{fmtVal(r.got)}</Text></span>;
      }
      return <Text style={{ fontSize: 12, color: "#475569" }} ellipsis={{ tooltip: r.detail }}>{r.detail || "—"}</Text>;
    } },
    { title: "Sources", dataIndex: "sources", key: "sources", width: 150,
      render: (s: ("screenshot" | "html")[]) => <SourceChips sources={s} /> },
    { title: "Conf.", key: "conf", width: 110, render: (_: unknown, r: MergedIssue) =>
      r.agreed
        ? <Tag color="success" style={{ fontWeight: 700 }}>agreed</Tag>
        : <Tag>single</Tag> },
  ];
  return (
    <Space direction="vertical" size={12} style={{ width: "100%" }}>
      <Space size={16} wrap align="center">
        {verdictTag(validation.verdict)}
        <Stat label="Critical" value={c?.critical ?? 0} color="#dc2626" />
        <Stat label="Moderate" value={c?.moderate ?? 0} color="#d97706" />
        <Stat label="Minor" value={c?.minor ?? 0} color="#94a3b8" />
        <Stat label="Total" value={c?.total ?? 0} />
        {validation.model && <Tag>{validation.model}</Tag>}
      </Space>
      <Table
        dataSource={issues.map((it, i) => ({ ...it, _k: i }))}
        rowKey="_k"
        columns={columns}
        size="small"
        tableLayout="fixed"
        pagination={false}
        rowClassName={(r: MergedIssue) => (r.agreed ? "qa-row-agreed" : "")}
        locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No issues — both checkers happy" /> }}
      />
      <Collapse
        size="small"
        items={[
          { key: "s", label: <Space><EyeOutlined /> Vision checker — raw</Space>, children: <RawReportPanel report={validation.sources?.screenshot} /> },
          { key: "h", label: <Space><FileSearchOutlined /> HTML checker — raw</Space>, children: <RawReportPanel report={validation.sources?.html} /> },
        ]}
      />
    </Space>
  );
}

function Stat({ label, value, color, icon }: { label: string; value: number; color?: string; icon?: React.ReactNode }) {
  return (
    <div>
      <div style={{ fontSize: 10, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>{label}</div>
      <div style={{ fontSize: 20, fontWeight: 700, color: color || "#1e293b", display: "flex", alignItems: "center", gap: 6 }}>
        {icon}{value}
      </div>
    </div>
  );
}
