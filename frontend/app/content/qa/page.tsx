"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  ConfigProvider, message, Statistic, Alert, Collapse, Empty, Spin,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  ExperimentOutlined, ThunderboltOutlined, ReloadOutlined, EyeOutlined,
  FileSearchOutlined, CheckCircleOutlined, CloseCircleOutlined,
  WarningOutlined, SafetyCertificateOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title, Paragraph } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const CBASE = `${API_BASE}/content-api`;

// ─── types (mirror dual_validate.py output) ─────────────────────────────────────

type IssueKind = "missing" | "extra" | "field";
type Severity = "high" | "medium" | "low";
type Source = "screenshot" | "html";

type MergedIssue = {
  kind: IssueKind;
  card_index: number | null;
  widget_type: string | null;
  field: string | null;
  expected: string | null;
  got: string | null;
  detail: string;
  evidence: string;
  severity: Severity;
  sources: Source[];
  agreed: boolean;
  confidence: number;
  confidence_label: "high" | "low";
};

type RawReport = {
  verdict?: string;
  summary?: string;
  confidence?: number | null;
  model?: string;
  missing_widgets?: { type?: string; description?: string; dom_evidence?: string; approximate_location?: string }[];
  extra_cards?: { card_index?: number; issue?: string }[];
  field_issues?: { card_index?: number; field?: string; expected?: unknown; got?: unknown; evidence?: string }[];
  error?: string;
};

type DualValidation = {
  status?: "queued" | "running" | "complete" | "failed";
  mode?: string;
  verdict?: "pass" | "issues_found" | "fail";
  issues?: MergedIssue[];
  counts?: { agreed: number; screenshot_only: number; html_only: number; total: number };
  sources?: { screenshot?: RawReport; html?: RawReport };
  model?: string;
  duration_ms?: number;
  validated_at?: string;
  error?: string;
  queued_at?: string;
  started_at?: string;
};

type RunDict = {
  id: number;
  url: string;
  model_name: string | null;
  cards_returned: number;
  validation: DualValidation | null;
};

// ─── helpers ────────────────────────────────────────────────────────────────────

const MODEL_OPTIONS = [
  { label: "Default (gpt-5.5)", value: "" },
  { label: "gpt-5.5", value: "gpt-5.5" },
  { label: "gpt-5.4", value: "gpt-5.4" },
  { label: "gpt-4o", value: "gpt-4o" },
];

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
}

function verdictTag(verdict?: string) {
  switch (verdict) {
    case "pass":
      return <Tag icon={<CheckCircleOutlined />} color="success" style={{ fontWeight: 700 }}>PASS</Tag>;
    case "fail":
      return <Tag icon={<CloseCircleOutlined />} color="error" style={{ fontWeight: 700 }}>FAIL</Tag>;
    case "issues_found":
      return <Tag icon={<WarningOutlined />} color="warning" style={{ fontWeight: 700 }}>ISSUES FOUND</Tag>;
    default:
      return <Tag>{verdict || "—"}</Tag>;
  }
}

const KIND_META: Record<IssueKind, { label: string; color: string }> = {
  missing: { label: "Missing", color: "volcano" },
  extra: { label: "Extra", color: "magenta" },
  field: { label: "Field", color: "blue" },
};

const SEV_META: Record<Severity, { color: string }> = {
  high: { color: "#dc2626" },
  medium: { color: "#d97706" },
  low: { color: "#64748b" },
};

function SourceChips({ sources }: { sources: Source[] }) {
  return (
    <Space size={4}>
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

function fmtVal(v: unknown): string {
  if (v === null || v === undefined || v === "") return "∅";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

// ─── raw source report panel ────────────────────────────────────────────────────

function RawReportPanel({ report }: { report?: RawReport }) {
  if (!report) return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No report" />;
  if (report.error) {
    return <Alert type="error" showIcon message="Checker failed" description={report.error} />;
  }
  return (
    <Space direction="vertical" size={10} style={{ width: "100%" }}>
      <Space size={10} wrap>
        {verdictTag(report.verdict)}
        {report.model && <Tag>{report.model}</Tag>}
        {report.confidence != null && <Tag>confidence {Number(report.confidence).toFixed(2)}</Tag>}
      </Space>
      {report.summary && <Paragraph style={{ marginBottom: 0, color: "#475569" }}>{report.summary}</Paragraph>}

      {!!report.missing_widgets?.length && (
        <div>
          <Text strong style={{ fontSize: 12 }}>Missing widgets ({report.missing_widgets.length})</Text>
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
            {report.missing_widgets.map((m, i) => (
              <li key={i} style={{ fontSize: 12, color: "#475569" }}>
                <Tag color="volcano" style={{ marginInlineEnd: 6 }}>{m.type || "?"}</Tag>
                {m.description}
                {(m.dom_evidence || m.approximate_location) && (
                  <Text type="secondary" style={{ fontSize: 11 }}> — {m.dom_evidence || m.approximate_location}</Text>
                )}
              </li>
            ))}
          </ul>
        </div>
      )}

      {!!report.extra_cards?.length && (
        <div>
          <Text strong style={{ fontSize: 12 }}>Extra cards ({report.extra_cards.length})</Text>
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
            {report.extra_cards.map((e, i) => (
              <li key={i} style={{ fontSize: 12, color: "#475569" }}>
                <Tag color="magenta" style={{ marginInlineEnd: 6 }}>#{e.card_index}</Tag>
                {e.issue}
              </li>
            ))}
          </ul>
        </div>
      )}

      {!!report.field_issues?.length && (
        <div>
          <Text strong style={{ fontSize: 12 }}>Field issues ({report.field_issues.length})</Text>
          <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
            {report.field_issues.map((f, i) => (
              <li key={i} style={{ fontSize: 12, color: "#475569" }}>
                <Tag color="blue" style={{ marginInlineEnd: 6 }}>#{f.card_index} · {f.field}</Tag>
                <Text code>{fmtVal(f.expected)}</Text> → <Text code>{fmtVal(f.got)}</Text>
                {f.evidence && <Text type="secondary" style={{ fontSize: 11 }}> — {f.evidence}</Text>}
              </li>
            ))}
          </ul>
        </div>
      )}

      {!report.missing_widgets?.length && !report.extra_cards?.length && !report.field_issues?.length && (
        <Text type="secondary" style={{ fontSize: 12 }}>No issues raised by this checker.</Text>
      )}
    </Space>
  );
}

// ─── merged issues table ────────────────────────────────────────────────────────

function IssuesTable({ issues }: { issues: MergedIssue[] }) {
  const columns: ColumnsType<MergedIssue> = [
    {
      title: "Kind", dataIndex: "kind", key: "kind", width: 90,
      render: (k: IssueKind) => <Tag color={KIND_META[k].color}>{KIND_META[k].label}</Tag>,
    },
    {
      title: "Target", key: "target", width: 160,
      render: (_: unknown, r: MergedIssue) => (
        <Space size={4} wrap>
          {r.card_index != null && <Tag>#{r.card_index}</Tag>}
          {r.widget_type && <Tag color="default">{r.widget_type}</Tag>}
          {r.field && <Text code style={{ fontSize: 12 }}>{r.field}</Text>}
        </Space>
      ),
    },
    {
      title: "Expected → Got", key: "delta", width: 220,
      render: (_: unknown, r: MergedIssue) => {
        if (r.kind === "field" && (r.expected != null || r.got != null)) {
          return (
            <span style={{ fontSize: 12 }}>
              <Text code>{fmtVal(r.expected)}</Text> → <Text code>{fmtVal(r.got)}</Text>
            </span>
          );
        }
        return <Text type="secondary" style={{ fontSize: 12 }}>{r.detail || "—"}</Text>;
      },
    },
    {
      title: "Detail / evidence", key: "detail",
      render: (_: unknown, r: MergedIssue) => (
        <Tooltip title={r.evidence || undefined}>
          <Text style={{ fontSize: 12, color: "#475569" }} ellipsis={{ tooltip: r.detail }}>
            {r.kind === "field" ? (r.evidence || r.detail) : r.detail}
          </Text>
        </Tooltip>
      ),
    },
    {
      title: "Severity", dataIndex: "severity", key: "severity", width: 100,
      render: (s: Severity) => (
        <Tag style={{ color: SEV_META[s].color, borderColor: SEV_META[s].color, background: "#fff", fontWeight: 600 }}>
          {s}
        </Tag>
      ),
    },
    {
      title: "Sources", dataIndex: "sources", key: "sources", width: 130,
      render: (s: Source[]) => <SourceChips sources={s} />,
    },
    {
      title: "Confidence", key: "confidence", width: 140,
      render: (_: unknown, r: MergedIssue) =>
        r.agreed ? (
          <Tooltip title="Both checkers agree — high confidence, eligible for autonomous fix">
            <Tag color="success" style={{ fontWeight: 700 }}>agreed · {r.confidence.toFixed(2)}</Tag>
          </Tooltip>
        ) : (
          <Tooltip title="Only one checker flagged this — route to a human">
            <Tag color="default" style={{ fontWeight: 600 }}>single · {r.confidence.toFixed(2)}</Tag>
          </Tooltip>
        ),
    },
  ];

  return (
    <Table
      dataSource={issues.map((it, i) => ({ ...it, _k: i }))}
      rowKey="_k"
      columns={columns}
      size="small"
      pagination={false}
      rowClassName={(r: MergedIssue) => (r.agreed ? "qa-row-agreed" : "")}
      locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No issues — both checkers are happy" /> }}
    />
  );
}

// ─── page ───────────────────────────────────────────────────────────────────────

export default function DualQaPage() {
  const [runId, setRunId] = React.useState<string>("");
  const [model, setModel] = React.useState<string>("");
  const [run, setRun] = React.useState<RunDict | null>(null);
  const [polling, setPolling] = React.useState(false);
  const [starting, setStarting] = React.useState(false);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const stopPolling = React.useCallback(() => {
    if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; }
    setPolling(false);
  }, []);

  React.useEffect(() => () => stopPolling(), [stopPolling]);

  const fetchRun = React.useCallback(async (id: number): Promise<RunDict | null> => {
    try {
      const r = await axios.get(`${CBASE}/runs/${id}`);
      return r.data as RunDict;
    } catch {
      return null;
    }
  }, []);

  const startPolling = React.useCallback((id: number) => {
    stopPolling();
    setPolling(true);
    pollRef.current = setInterval(async () => {
      const data = await fetchRun(id);
      if (data) {
        setRun(data);
        const st = data.validation?.status;
        if (st === "complete" || st === "failed") {
          stopPolling();
          if (st === "failed") message.error("Dual validation failed");
          else message.success("Dual validation complete");
        }
      }
    }, 3000);
  }, [fetchRun, stopPolling]);

  const loadExisting = async () => {
    const id = parseInt(runId, 10);
    if (!id) { message.warning("Enter a run ID"); return; }
    const data = await fetchRun(id);
    if (!data) { message.error("Run not found"); return; }
    setRun(data);
    if (data.validation?.status === "running" || data.validation?.status === "queued") {
      startPolling(id);
    }
  };

  const runDual = async () => {
    const id = parseInt(runId, 10);
    if (!id) { message.warning("Enter a run ID"); return; }
    setStarting(true);
    try {
      const r = await axios.post(`${CBASE}/runs/${id}/validate-dual`, model ? { model } : {});
      setRun(r.data as RunDict);
      startPolling(id);
      message.info("Dual validation queued — running screenshot + HTML checkers");
    } catch (e: unknown) {
      const detail = axios.isAxiosError(e) ? e.response?.data?.detail : null;
      message.error(detail || "Failed to start dual validation");
    } finally {
      setStarting(false);
    }
  };

  const v = run?.validation || null;
  const isDual = v?.mode === "dual";
  const inFlight = v?.status === "queued" || v?.status === "running";
  const counts = v?.counts;

  return (
    <ConfigProvider>
      <style>{`.qa-row-agreed > td { background: #f0fdf4 !important; }`}</style>
      <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="qa" />
        <div style={{ marginBottom: 12 }}>
          <Title level={3} style={{ margin: 0 }}>Dual QA — cross-checked validation</Title>
          <Text type="secondary">
            Run the screenshot (vision) and HTML (DOM) checkers together. Issues both agree on are high-confidence;
            single-source issues are routed to a human.
          </Text>
          <div className="title-accent" style={{ marginTop: 8 }} />
        </div>

        <Card size="small" className="elevate" style={{ marginBottom: 16 }}>
          <Space wrap align="end" size={12}>
            <div>
              <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Run ID</Text>
              <Input
                style={{ width: 160 }}
                placeholder="e.g. 1234"
                value={runId}
                onChange={(e) => setRunId(e.target.value.replace(/[^0-9]/g, ""))}
                onPressEnter={loadExisting}
                prefix={<ExperimentOutlined />}
              />
            </div>
            <div>
              <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Validation model</Text>
              <Select style={{ width: 200 }} value={model} onChange={setModel} options={MODEL_OPTIONS} />
            </div>
            <Button onClick={loadExisting} icon={<ReloadOutlined />}>Load existing</Button>
            <Button type="primary" className="gradient-btn" icon={<ThunderboltOutlined />} loading={starting} onClick={runDual}>
              Run dual validation
            </Button>
          </Space>
        </Card>

        {inFlight && (
          <Card size="small" className="elevate fade-in" style={{ marginBottom: 16, textAlign: "center" }}>
            <Space direction="vertical" size={8}>
              <Spin />
              <Text type="secondary">
                {v?.status === "queued" ? "Queued…" : "Running screenshot + HTML checkers concurrently…"}
              </Text>
            </Space>
          </Card>
        )}

        {run && v?.status === "failed" && (
          <Alert
            type="error" showIcon style={{ marginBottom: 16 }}
            message="Validation failed"
            description={v.error || "Unknown error"}
          />
        )}

        {run && v && !isDual && v.status === "complete" && (
          <Alert
            type="info" showIcon style={{ marginBottom: 16 }}
            message="This run was validated with the single (screenshot-only) checker"
            description="Click “Run dual validation” to cross-check it with the HTML (DOM) checker as well."
          />
        )}

        {run && (
          <Card
            size="small" className="elevate fade-in" style={{ marginBottom: 16 }}
            title={
              <Space size={10} wrap>
                <Text strong>Run #{run.id}</Text>
                <Text type="secondary" style={{ fontWeight: 400 }}>{urlLabel(run.url)}</Text>
              </Space>
            }
            extra={run.model_name && <Tag>{run.model_name}</Tag>}
          >
            {isDual && v.status === "complete" ? (
              <Space direction="vertical" size={16} style={{ width: "100%" }}>
                <Space size={24} wrap align="center">
                  <Space direction="vertical" size={2}>
                    <Text style={{ fontSize: 11, color: "#64748b" }}>Combined verdict</Text>
                    {verdictTag(v.verdict)}
                  </Space>
                  <Statistic title="Agreed" value={counts?.agreed ?? 0} prefix={<SafetyCertificateOutlined style={{ color: "#16a34a" }} />} valueStyle={{ color: "#16a34a" }} />
                  <Statistic title="Vision only" value={counts?.screenshot_only ?? 0} valueStyle={{ color: "#7c3aed" }} />
                  <Statistic title="HTML only" value={counts?.html_only ?? 0} valueStyle={{ color: "#2563eb" }} />
                  <Statistic title="Total issues" value={counts?.total ?? 0} />
                  {v.duration_ms != null && (
                    <Space direction="vertical" size={2}>
                      <Text style={{ fontSize: 11, color: "#64748b" }}>Duration</Text>
                      <Text>{(v.duration_ms / 1000).toFixed(1)}s</Text>
                    </Space>
                  )}
                  {v.model && (
                    <Space direction="vertical" size={2}>
                      <Text style={{ fontSize: 11, color: "#64748b" }}>Model</Text>
                      <Tag>{v.model}</Tag>
                    </Space>
                  )}
                </Space>

                <div>
                  <Text strong style={{ fontSize: 13 }}>Merged issues</Text>
                  <div style={{ marginTop: 8 }}>
                    <IssuesTable issues={v.issues || []} />
                  </div>
                </div>

                <Collapse
                  size="small"
                  items={[
                    {
                      key: "screenshot",
                      label: <Space><EyeOutlined /> Screenshot (vision) checker — raw report</Space>,
                      children: <RawReportPanel report={v.sources?.screenshot} />,
                    },
                    {
                      key: "html",
                      label: <Space><FileSearchOutlined /> HTML (DOM) checker — raw report</Space>,
                      children: <RawReportPanel report={v.sources?.html} />,
                    },
                  ]}
                />
              </Space>
            ) : !inFlight && v?.status !== "failed" ? (
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description="No dual-validation result yet — run it above."
              />
            ) : null}
          </Card>
        )}
      </div>
    </ConfigProvider>
  );
}
