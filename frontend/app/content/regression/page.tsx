"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card, Typography, Input, Select, Button, Space, Tag, Tooltip, Table,
  ConfigProvider, Tabs, Checkbox, message, Progress, Empty, Statistic, Alert, Popconfirm,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  ExperimentOutlined, ThunderboltOutlined, DeleteOutlined, ReloadOutlined,
  SafetyCertificateOutlined, WarningOutlined, ArrowUpOutlined, ArrowDownOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";
import { getApiBase } from "@/src/lib/api";

const { Text, Title } = Typography;


// ─── types ────────────────────────────────────────────────────────────────────

type Fixture = {
  case_id: string;
  section: string;
  vertical_slug: string | null;
  url: string;
  page_type: string | null;
  vertical: string | null;
  region: string | null;
  n_cards: number;
  source_run_id: number | null;
  approved_by: string | null;
  captured_at: string | null;
  notes: string | null;
};

type FixtureSection = {
  section: string;
  vertical_slug: string | null;
  n_cases: number;
  fixtures: Fixture[];
};

type CardDesc = {
  identity: string;
  card_type: string | null;
  product_name: string | null;
  brand_name: string | null;
};

type Mismatch = {
  field: string;
  expected: unknown;
  actual: unknown;
  partial: number;
};

type FieldIssue = CardDesc & {
  field_score: number;
  mismatches: Mismatch[];
};

type CaseResult = {
  case_id: string;
  section: string;
  vertical_slug: string | null;
  url: string;
  ok: boolean;
  score: number;
  n_expected?: number;
  n_actual?: number;
  n_matched?: number;
  missing?: CardDesc[];
  extra?: CardDesc[];
  field_issues?: FieldIssue[];
  mean_field_score?: number;
  error?: string;
};

type SectionRollup = {
  section: string;
  vertical_slug: string | null;
  n_cases: number;
  mean_score: number;
  min_score: number;
  cases?: CaseResult[];
};

type JobView = {
  job_id: string;
  status: "pending" | "running" | "complete" | "error";
  section: string | null;
  model: string | null;
  label: string | null;
  started_at: string | null;
  finished_at: string | null;
  error: string | null;
  overall_mean_score?: number;
  n_cases?: number;
  sections?: SectionRollup[];
  rollup?: {
    overall_mean_score: number;
    n_cases: number;
    sections: Record<string, SectionRollup>;
  };
};

// ─── helpers ──────────────────────────────────────────────────────────────────

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
}

function scoreColor(s: number): string {
  if (s >= 0.9) return "#16a34a";
  if (s >= 0.75) return "#65a30d";
  if (s >= 0.5) return "#d97706";
  return "#dc2626";
}

function ScorePill({ score }: { score: number }) {
  return (
    <Tag style={{ fontWeight: 700, color: scoreColor(score), borderColor: scoreColor(score), background: "#fff" }}>
      {score.toFixed(3)}
    </Tag>
  );
}

function fmtVal(v: unknown): string {
  if (v === null || v === undefined) return "∅";
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

// ─── Fixtures tab ─────────────────────────────────────────────────────────────

function FixturesTab({ onChanged }: { onChanged: () => void }) {
  const [data, setData] = React.useState<{ n_fixtures: number; n_sections: number; sections: FixtureSection[] }>({
    n_fixtures: 0, n_sections: 0, sections: [],
  });
  const [loading, setLoading] = React.useState(false);
  const [runId, setRunId] = React.useState<string>("");
  const [capSection, setCapSection] = React.useState<string>("");
  const [notes, setNotes] = React.useState<string>("");
  const [allowUnapproved, setAllowUnapproved] = React.useState(false);
  const [capturing, setCapturing] = React.useState(false);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getApiBase()}/regression-api/fixtures`);
      setData(r.data);
    } catch {
      message.error("Failed to load fixtures");
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { load(); }, [load]);

  const capture = async () => {
    const id = parseInt(runId, 10);
    if (!id) { message.warning("Enter a run ID"); return; }
    setCapturing(true);
    try {
      const r = await axios.post(`${getApiBase()}/regression-api/fixtures/capture`, {
        run_id: id,
        section: capSection || undefined,
        notes: notes || undefined,
        allow_unapproved: allowUnapproved,
      });
      message.success(`Froze golden: ${r.data.fixture.section} / ${r.data.fixture.case_id}`);
      setRunId(""); setNotes("");
      await load();
      onChanged();
    } catch (e: unknown) {
      const detail = axios.isAxiosError(e) ? e.response?.data?.detail : null;
      message.error(detail || "Capture failed");
    } finally {
      setCapturing(false);
    }
  };

  const remove = async (section: string, caseId: string) => {
    try {
      await axios.delete(`${getApiBase()}/regression-api/fixtures/${encodeURIComponent(section)}/${encodeURIComponent(caseId)}`);
      message.success("Deleted");
      await load();
      onChanged();
    } catch {
      message.error("Delete failed");
    }
  };

  const columns: ColumnsType<Fixture> = [
    {
      title: "Page",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space direction="vertical" size={2}>
          <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>{urlLabel(u)}</a>
          <Space size={4} wrap>
            {r.page_type && <Tag style={{ fontSize: 10 }} color="blue">{r.page_type}</Tag>}
            {r.region && <Tag style={{ fontSize: 10 }}>{r.region}</Tag>}
            {r.notes && <Tooltip title={r.notes}><Tag style={{ fontSize: 10 }} color="purple">note</Tag></Tooltip>}
          </Space>
        </Space>
      ),
    },
    { title: "Cards", dataIndex: "n_cards", key: "n_cards", width: 70, align: "center" },
    {
      title: "Source",
      key: "source",
      width: 160,
      render: (_: unknown, r) => (
        <Space direction="vertical" size={0}>
          {r.source_run_id && (
            <a href={`/catalogue/content/runs?run=${r.source_run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#6366f1" }}>
              <ExperimentOutlined /> Run #{r.source_run_id}
            </a>
          )}
          {r.approved_by && <Text style={{ fontSize: 10 }} type="secondary">by {r.approved_by}</Text>}
          {r.captured_at && <Text style={{ fontSize: 10 }} type="secondary">{new Date(r.captured_at).toLocaleDateString("en-GB")}</Text>}
        </Space>
      ),
    },
    {
      title: "",
      key: "actions",
      width: 50,
      render: (_: unknown, r) => (
        <Popconfirm title="Delete this golden?" onConfirm={() => remove(r.section, r.case_id)} okText="Delete" okButtonProps={{ danger: true }}>
          <Button size="small" type="text" danger icon={<DeleteOutlined />} />
        </Popconfirm>
      ),
    },
  ];

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card size="small" className="elevate" title="Freeze an approved run as a golden">
        <Space wrap align="end" size={12}>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Run ID</Text>
            <Input value={runId} onChange={(e) => setRunId(e.target.value)} placeholder="e.g. 1234" style={{ width: 120 }} />
          </div>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Section override (optional)</Text>
            <Input value={capSection} onChange={(e) => setCapSection(e.target.value)} placeholder="auto-detected" style={{ width: 160 }} />
          </div>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Notes (optional)</Text>
            <Input value={notes} onChange={(e) => setNotes(e.target.value)} placeholder="e.g. FPO edge case" style={{ width: 220 }} />
          </div>
          <Checkbox checked={allowUnapproved} onChange={(e) => setAllowUnapproved(e.target.checked)}>
            Allow unapproved
          </Checkbox>
          <Button type="primary" className="gradient-btn" loading={capturing} onClick={capture} icon={<SafetyCertificateOutlined />}>
            Freeze as golden
          </Button>
        </Space>
        <div style={{ marginTop: 8 }}>
          <Text type="secondary" style={{ fontSize: 12 }}>
            Re-fetches the page HTML and stores it gzipped so the case replays offline and deterministically.
            Refuses runs that aren&apos;t human-approved unless &quot;Allow unapproved&quot; is ticked.
          </Text>
        </div>
      </Card>

      <Card
        size="small"
        className="elevate"
        title={`Golden fixtures — ${data.n_fixtures} cases across ${data.n_sections} sections`}
        extra={<Button size="small" icon={<ReloadOutlined />} onClick={load}>Refresh</Button>}
      >
        {loading ? <div className="loading-bar" /> : null}
        {data.sections.length === 0 ? (
          <Empty description="No goldens yet — freeze an approved run above to start a section's baseline." />
        ) : (
          <Space direction="vertical" size={20} style={{ width: "100%" }}>
            {data.sections.map((sec) => (
              <div key={sec.section}>
                <Space style={{ marginBottom: 8 }} align="center">
                  <Title level={5} style={{ margin: 0 }}>{sec.section}</Title>
                  {sec.vertical_slug && <Tag color="geekblue">{sec.vertical_slug}</Tag>}
                  <Text type="secondary">{sec.n_cases} case{sec.n_cases === 1 ? "" : "s"}</Text>
                </Space>
                <Table<Fixture>
                  dataSource={sec.fixtures}
                  columns={columns}
                  rowKey={(r) => r.case_id}
                  pagination={false}
                  size="small"
                />
              </div>
            ))}
          </Space>
        )}
      </Card>
    </Space>
  );
}

// ─── Case-diff detail ─────────────────────────────────────────────────────────

function cardLabel(c: CardDesc): string {
  const name = [c.brand_name, c.product_name].filter(Boolean).join(" · ");
  return name || c.identity;
}

function CaseDetail({ c }: { c: CaseResult }) {
  if (!c.ok) {
    return <Alert type="error" showIcon message={`Case errored: ${c.error || "unknown"}`} />;
  }
  const issues = c.field_issues || [];
  const missing = c.missing || [];
  const extra = c.extra || [];
  return (
    <Space direction="vertical" size={10} style={{ width: "100%" }}>
      <Space size={16} wrap>
        <Statistic title="Expected" value={c.n_expected ?? 0} valueStyle={{ fontSize: 16 }} />
        <Statistic title="Actual" value={c.n_actual ?? 0} valueStyle={{ fontSize: 16 }} />
        <Statistic title="Matched" value={c.n_matched ?? 0} valueStyle={{ fontSize: 16 }} />
        <Statistic title="Mean field" value={c.mean_field_score ?? 0} precision={3} valueStyle={{ fontSize: 16 }} />
      </Space>
      {missing.length > 0 && (
        <Alert type="warning" showIcon message={`${missing.length} expected card(s) missing from output`}
          description={
            <Space size={6} wrap>
              {missing.map((m, i) => (
                <Tag key={i} color="orange" style={{ fontSize: 11 }}>{m.card_type}: {cardLabel(m)}</Tag>
              ))}
            </Space>
          } />
      )}
      {extra.length > 0 && (
        <Alert type="info" showIcon message={`${extra.length} extra card(s) the model invented`}
          description={
            <Space size={6} wrap>
              {extra.map((m, i) => (
                <Tag key={i} color="blue" style={{ fontSize: 11 }}>{m.card_type}: {cardLabel(m)}</Tag>
              ))}
            </Space>
          } />
      )}
      {issues.length > 0 ? (
        <Table<FieldIssue>
          dataSource={issues}
          rowKey={(r, i) => `${r.identity}-${i}`}
          pagination={false}
          size="small"
          columns={[
            { title: "Card", key: "card", render: (_: unknown, r) => (
              <Space direction="vertical" size={0}>
                <Text strong style={{ fontSize: 12 }}>{cardLabel(r)}</Text>
                {r.card_type && <Tag style={{ fontSize: 10 }} color="blue">{r.card_type}</Tag>}
              </Space>
            ) },
            { title: "Field deviations", key: "mismatches", render: (_: unknown, r) => (
              <Space direction="vertical" size={4} style={{ width: "100%" }}>
                {r.mismatches.map((m, i) => (
                  <Space key={i} size={8} wrap>
                    <Tag style={{ fontSize: 10 }}>{m.field}</Tag>
                    <Text type="secondary" style={{ fontSize: 11 }}>golden</Text>
                    <Text code style={{ fontSize: 11 }}>{fmtVal(m.expected)}</Text>
                    <Text type="secondary" style={{ fontSize: 11 }}>→ got</Text>
                    <Text code style={{ fontSize: 11, color: scoreColor(m.partial) }}>{fmtVal(m.actual)}</Text>
                  </Space>
                ))}
              </Space>
            ) },
            { title: "Field score", dataIndex: "field_score", key: "field_score", width: 100, render: (v: number) => <ScorePill score={v} /> },
          ]}
        />
      ) : (
        missing.length === 0 && extra.length === 0 && <Alert type="success" showIcon message="Clean match — no field deviations." />
      )}
    </Space>
  );
}

// ─── Scoreboard for one finished run ──────────────────────────────────────────

function Scoreboard({ job }: { job: JobView }) {
  const rollup = job.rollup;
  if (!rollup) return null;
  const sections = Object.values(rollup.sections).sort((a, b) => a.mean_score - b.mean_score);

  const sectionCols: ColumnsType<SectionRollup> = [
    { title: "Section", dataIndex: "section", key: "section", render: (v: string, r) => (
      <Space><Text strong>{v}</Text>{r.vertical_slug && <Tag color="geekblue" style={{ fontSize: 10 }}>{r.vertical_slug}</Tag>}</Space>
    ) },
    { title: "Cases", dataIndex: "n_cases", key: "n_cases", width: 70, align: "center" },
    { title: "Mean score", dataIndex: "mean_score", key: "mean_score", width: 200,
      render: (v: number) => <Progress percent={Math.round(v * 100)} size="small" strokeColor={scoreColor(v)} format={() => v.toFixed(3)} /> },
    { title: "Worst case", dataIndex: "min_score", key: "min_score", width: 110, render: (v: number) => <ScorePill score={v} /> },
  ];

  return (
    <Space direction="vertical" size={14} style={{ width: "100%" }}>
      <Space size={28} wrap>
        <Statistic title="Overall mean" value={rollup.overall_mean_score} precision={3}
          valueStyle={{ color: scoreColor(rollup.overall_mean_score), fontWeight: 700 }} />
        <Statistic title="Cases" value={rollup.n_cases} />
        <Statistic title="Sections" value={Object.keys(rollup.sections).length} />
        {job.model && <Statistic title="Model" value={job.model} valueStyle={{ fontSize: 16 }} />}
      </Space>
      <Table<SectionRollup>
        dataSource={sections}
        columns={sectionCols}
        rowKey={(r) => r.section}
        pagination={false}
        size="small"
        expandable={{
          expandedRowRender: (sec) => (
            <Table<CaseResult>
              dataSource={sec.cases || []}
              rowKey={(r) => r.case_id}
              pagination={false}
              size="small"
              columns={[
                { title: "Case", dataIndex: "url", key: "url", render: (u: string) => <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>{urlLabel(u)}</a> },
                { title: "Score", dataIndex: "score", key: "score", width: 110, render: (v: number) => <ScorePill score={v} /> },
                { title: "Cards", key: "cards", width: 120, render: (_: unknown, r) => <Text style={{ fontSize: 11 }} type="secondary">{r.n_matched ?? 0}/{r.n_expected ?? 0} matched{(r.n_actual ?? 0) > (r.n_matched ?? 0) ? ` · +${(r.n_actual ?? 0) - (r.n_matched ?? 0)}` : ""}</Text> },
              ]}
              expandable={{ expandedRowRender: (c) => <CaseDetail c={c} /> }}
            />
          ),
        }}
      />
    </Space>
  );
}

// ─── Runs tab ─────────────────────────────────────────────────────────────────

function RunsTab({ sections, refreshToken }: { sections: FixtureSection[]; refreshToken: number }) {
  const [jobs, setJobs] = React.useState<JobView[]>([]);
  const [section, setSection] = React.useState<string | undefined>(undefined);
  const [model, setModel] = React.useState<string>("");
  const [starting, setStarting] = React.useState(false);
  const [selected, setSelected] = React.useState<JobView | null>(null);

  const loadJobs = React.useCallback(async () => {
    try {
      const r = await axios.get(`${getApiBase()}/regression-api/runs`);
      setJobs(r.data.jobs);
      return r.data.jobs as JobView[];
    } catch { return []; }
  }, []);

  React.useEffect(() => { loadJobs(); }, [loadJobs, refreshToken]);

  // Poll while any job is active.
  React.useEffect(() => {
    const active = jobs.some((j) => j.status === "pending" || j.status === "running");
    if (!active) return;
    const t = setInterval(loadJobs, 3000);
    return () => clearInterval(t);
  }, [jobs, loadJobs]);

  const start = async () => {
    setStarting(true);
    try {
      await axios.post(`${getApiBase()}/regression-api/runs`, {
        section: section || undefined,
        model: model || undefined,
      });
      message.success("Regression run started");
      await loadJobs();
    } catch (e: unknown) {
      const detail = axios.isAxiosError(e) ? e.response?.data?.detail : null;
      message.error(detail || "Could not start run");
    } finally {
      setStarting(false);
    }
  };

  const openJob = async (job: JobView) => {
    try {
      const r = await axios.get(`${getApiBase()}/regression-api/runs/${job.job_id}?full=true`);
      setSelected(r.data);
    } catch {
      message.error("Could not load run detail");
    }
  };

  const statusTag = (s: JobView["status"]) => {
    const map: Record<string, { c: string; t: string }> = {
      pending: { c: "default", t: "pending" },
      running: { c: "processing", t: "running" },
      complete: { c: "success", t: "complete" },
      error: { c: "error", t: "error" },
    };
    const m = map[s];
    return <Tag color={m.c}>{m.t}</Tag>;
  };

  const jobCols: ColumnsType<JobView> = [
    { title: "Run", key: "label", render: (_: unknown, r) => (
      <Space direction="vertical" size={0}>
        <Text strong style={{ fontSize: 12 }}>{r.label || r.section || "all"}</Text>
        <Text type="secondary" style={{ fontSize: 10 }}>{r.started_at ? new Date(r.started_at).toLocaleTimeString() : ""}</Text>
      </Space>
    ) },
    { title: "Status", dataIndex: "status", key: "status", width: 110, render: (s: JobView["status"]) => statusTag(s) },
    { title: "Scope", key: "scope", width: 120, render: (_: unknown, r) => <Tag>{r.section || "all sections"}</Tag> },
    { title: "Mean", key: "mean", width: 100, render: (_: unknown, r) => r.overall_mean_score != null ? <ScorePill score={r.overall_mean_score} /> : <Text type="secondary">—</Text> },
    { title: "Cases", dataIndex: "n_cases", key: "n_cases", width: 70, align: "center", render: (v: number | undefined) => v ?? "—" },
    { title: "", key: "open", width: 90, render: (_: unknown, r) => r.status === "complete"
      ? <Button size="small" onClick={() => openJob(r)}>View</Button>
      : r.status === "error" ? <Tooltip title={r.error}><WarningOutlined style={{ color: "#dc2626" }} /></Tooltip> : null },
  ];

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card size="small" className="elevate" title="Run regression">
        <Space wrap align="end" size={12}>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Section</Text>
            <Select
              allowClear placeholder="All sections" style={{ width: 200 }}
              value={section} onChange={setSection}
              options={sections.map((s) => ({ label: `${s.section} (${s.n_cases})`, value: s.section }))}
            />
          </div>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Model override (optional)</Text>
            <Input value={model} onChange={(e) => setModel(e.target.value)} placeholder="default" style={{ width: 160 }} />
          </div>
          <Button type="primary" className="gradient-btn" loading={starting} onClick={start} icon={<ThunderboltOutlined />}>
            Run regression
          </Button>
        </Space>
        <div style={{ marginTop: 8 }}>
          <Text type="secondary" style={{ fontSize: 12 }}>
            Replays each golden through extract_beta and scores it. One OpenAI call per fixture, so a full run takes a moment — results stream into the table below.
          </Text>
        </div>
      </Card>

      <Card size="small" className="elevate" title="Runs"
        extra={<Button size="small" icon={<ReloadOutlined />} onClick={loadJobs}>Refresh</Button>}>
        {jobs.length === 0 ? <Empty description="No runs yet" /> : (
          <Table<JobView> dataSource={jobs} columns={jobCols} rowKey={(r) => r.job_id} pagination={false} size="small" />
        )}
      </Card>

      {selected && selected.rollup && (
        <Card size="small" className="elevate fade-in"
          title={<Space>Scoreboard — <Tag>{selected.label || selected.section || "all"}</Tag></Space>}
          extra={<Button size="small" onClick={() => setSelected(null)}>Close</Button>}>
          <Scoreboard job={selected} />
        </Card>
      )}
    </Space>
  );
}

// ─── Compare tab ──────────────────────────────────────────────────────────────

type CompareResult = {
  baseline: { job_id: string; label: string | null };
  candidate: { job_id: string; label: string | null };
  deltas: Record<string, { baseline: number; candidate: number; delta: number }>;
  improved: string[];
  regressed: string[];
  safe_to_apply: boolean;
  overall_delta: number;
  tolerance: number;
};

function CompareTab() {
  const [jobs, setJobs] = React.useState<JobView[]>([]);
  const [baseId, setBaseId] = React.useState<string | undefined>();
  const [candId, setCandId] = React.useState<string | undefined>();
  const [result, setResult] = React.useState<CompareResult | null>(null);
  const [loading, setLoading] = React.useState(false);

  const load = React.useCallback(async () => {
    try {
      const r = await axios.get(`${getApiBase()}/regression-api/runs`);
      setJobs((r.data.jobs as JobView[]).filter((j) => j.status === "complete"));
    } catch { /* ignore */ }
  }, []);
  React.useEffect(() => { load(); }, [load]);

  const compare = async () => {
    if (!baseId || !candId) { message.warning("Pick a baseline and a candidate run"); return; }
    setLoading(true);
    try {
      const r = await axios.post(`${getApiBase()}/regression-api/compare`, { baseline_job_id: baseId, candidate_job_id: candId });
      setResult(r.data);
    } catch (e: unknown) {
      const detail = axios.isAxiosError(e) ? e.response?.data?.detail : null;
      message.error(detail || "Compare failed");
    } finally {
      setLoading(false);
    }
  };

  const opts = jobs.map((j) => ({
    label: `${j.label || j.section || "all"} · ${j.overall_mean_score?.toFixed(3) ?? "?"} · ${j.started_at ? new Date(j.started_at).toLocaleTimeString() : ""}`,
    value: j.job_id,
  }));

  const deltaRows = result ? Object.entries(result.deltas).map(([section, d]) => ({ section, ...d })) : [];

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <Card size="small" className="elevate" title="Compare two runs (baseline prompt vs candidate prompt)"
        extra={<Button size="small" icon={<ReloadOutlined />} onClick={load}>Refresh</Button>}>
        <Space wrap align="end" size={12}>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Baseline</Text>
            <Select style={{ width: 320 }} placeholder="Baseline run" value={baseId} onChange={setBaseId} options={opts} />
          </div>
          <div>
            <Text style={{ fontSize: 11, display: "block", color: "#64748b" }}>Candidate</Text>
            <Select style={{ width: 320 }} placeholder="Candidate run" value={candId} onChange={setCandId} options={opts} />
          </div>
          <Button type="primary" className="gradient-btn" loading={loading} onClick={compare}>Compare</Button>
        </Space>
      </Card>

      {result && (
        <Card size="small" className="elevate fade-in" title="Comparison">
          <Space direction="vertical" size={14} style={{ width: "100%" }}>
            <Alert
              type={result.safe_to_apply ? "success" : "error"}
              showIcon
              icon={result.safe_to_apply ? <SafetyCertificateOutlined /> : <WarningOutlined />}
              message={result.safe_to_apply
                ? "Safe to apply — no section regressed beyond tolerance."
                : `Not safe — ${result.regressed.length} section(s) regressed: ${result.regressed.join(", ")}`}
              description={`Overall delta ${result.overall_delta >= 0 ? "+" : ""}${result.overall_delta.toFixed(3)} · tolerance ±${result.tolerance} · improved: ${result.improved.join(", ") || "none"}`}
            />
            <Table
              dataSource={deltaRows}
              rowKey={(r) => r.section}
              pagination={false}
              size="small"
              columns={[
                { title: "Section", dataIndex: "section", key: "section", render: (v: string) => <Text strong>{v}</Text> },
                { title: "Baseline", dataIndex: "baseline", key: "baseline", width: 110, render: (v: number) => <ScorePill score={v} /> },
                { title: "Candidate", dataIndex: "candidate", key: "candidate", width: 110, render: (v: number) => <ScorePill score={v} /> },
                { title: "Delta", dataIndex: "delta", key: "delta", width: 140, render: (v: number) => (
                  <Tag color={v > result.tolerance ? "green" : v < -result.tolerance ? "red" : "default"} style={{ fontWeight: 700 }}>
                    {v > 0 ? <ArrowUpOutlined /> : v < 0 ? <ArrowDownOutlined /> : null} {v >= 0 ? "+" : ""}{v.toFixed(3)}
                  </Tag>
                ) },
              ]}
            />
          </Space>
        </Card>
      )}
    </Space>
  );
}

// ─── page ─────────────────────────────────────────────────────────────────────

export default function RegressionPage() {
  const [sections, setSections] = React.useState<FixtureSection[]>([]);
  const [refreshToken, setRefreshToken] = React.useState(0);

  const loadSections = React.useCallback(async () => {
    try {
      const r = await axios.get(`${getApiBase()}/regression-api/fixtures`);
      setSections(r.data.sections);
    } catch { /* ignore */ }
  }, []);
  React.useEffect(() => { loadSections(); }, [loadSections]);

  const bump = React.useCallback(() => { setRefreshToken((t) => t + 1); loadSections(); }, [loadSections]);

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="regression" />
        <div style={{ marginBottom: 12 }}>
          <Title level={3} style={{ margin: 0 }}>Regression harness</Title>
          <Text type="secondary">
            Freeze approved runs as goldens, replay them through extract_beta, and gate prompt changes on per-section scores.
          </Text>
          <div className="title-accent" style={{ marginTop: 8 }} />
        </div>
        <Tabs
          defaultActiveKey="fixtures"
          items={[
            { key: "fixtures", label: "Fixtures", children: <FixturesTab onChanged={bump} /> },
            { key: "runs", label: "Runs", children: <RunsTab sections={sections} refreshToken={refreshToken} /> },
            { key: "compare", label: "Compare", children: <CompareTab /> },
          ]}
        />
      </div>
    </ConfigProvider>
  );
}
