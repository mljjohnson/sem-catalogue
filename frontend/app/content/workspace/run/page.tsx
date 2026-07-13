"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams, useRouter } from "next/navigation";
import axios from "axios";
import {
  Button, Space, Tag, Spin, Empty, Collapse, App, Popconfirm, Typography, Alert, Drawer, Dropdown,
} from "antd";
import {
  SafetyCertificateOutlined, CheckOutlined, StarFilled, ReloadOutlined,
  ExportOutlined, RedoOutlined, HistoryOutlined, DatabaseOutlined,
  ThunderboltOutlined, DownOutlined, RobotOutlined, DownloadOutlined,
} from "@ant-design/icons";
import {
  getCBase, getRBase, getIBase, DualValidation, ValidationReview, verdictTag, urlLabel,
} from "../shared";
import { GroupedCards, Card_ } from "../../cardsTable";

const { Text } = Typography;
const REVIEWER = "workspace";

type RunDetail = {
  id: number;
  url: string;
  run_at: string | null;
  model_name: string | null;
  contexts_sent: number | null;
  cards_returned: number;
  cards: Card_[];
  debug: Record<string, unknown> | null;
  validation: DualValidation | null;
  human_review_status: string | null;
  human_reviewed_by: string | null;
  human_reviewed_at: string | null;
  human_review_notes: string | null;
};

type RunSummary = {
  id: number;
  run_at: string | null;
  cards_returned: number;
  model_name: string | null;
  validation: DualValidation | null;
  human_review_status: string | null;
};

function HeaderStat({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div>
      <div style={{ fontSize: 10, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>{label}</div>
      <div style={{ fontSize: 14, fontWeight: 600, color: "#1e293b" }}>{children}</div>
    </div>
  );
}

function RunDetailInner() {
  const { message } = App.useApp();
  const sp = useSearchParams();
  const router = useRouter();
  const id = sp.get("id") || "";
  const vertical = sp.get("v") || "";
  const pageType = sp.get("pt") || "";
  const region = sp.get("region") || "us";

  const [run, setRun] = React.useState<RunDetail | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [busy, setBusy] = React.useState<string | null>(null);
  const [history, setHistory] = React.useState<RunSummary[]>([]);
  const [historyLoading, setHistoryLoading] = React.useState(false);
  const [htmlOpen, setHtmlOpen] = React.useState(false);
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const runTo = React.useCallback((newId: number | string) => {
    const params = new URLSearchParams({
      id: String(newId), v: vertical, pt: pageType, region,
    });
    router.push(`/content/workspace/run?${params.toString()}`);
  }, [router, vertical, pageType, region]);

  const fetchRun = React.useCallback(async (silent = false) => {
    if (!id) return null;
    if (!silent) setLoading(true);
    try {
      const r = await axios.get(`${getCBase()}/runs/${id}`);
      setRun(r.data);
      return r.data as RunDetail;
    } catch {
      message.error("Failed to load run");
      return null;
    } finally {
      if (!silent) setLoading(false);
    }
  }, [id]);

  React.useEffect(() => { fetchRun(); }, [fetchRun]);

  // Page history: all prior runs for this run's URL, newest-first. Re-fetched
  // whenever the URL changes (i.e. navigating between runs of different pages).
  const runUrl = run?.url || "";
  const fetchHistory = React.useCallback(async (url: string) => {
    if (!url) return;
    setHistoryLoading(true);
    try {
      const r = await axios.get(`${getCBase()}/runs`, { params: { url, limit: 50, slim: 1 } });
      const rows: RunSummary[] = (r.data || []).slice().sort(
        (a: RunSummary, b: RunSummary) => (b.run_at || "").localeCompare(a.run_at || ""),
      );
      setHistory(rows);
    } catch {
      setHistory([]);
    } finally {
      setHistoryLoading(false);
    }
  }, []);

  React.useEffect(() => { fetchHistory(runUrl); }, [runUrl, fetchHistory]);

  // Poll while EITHER the extraction is still running (a freshly re-catalogued
  // run lands here as pending/running with no cards yet) OR dual validation is
  // queued/running. Without the extraction case, a re-catalogue navigation
  // would sit on an empty page until the user manually refreshed.
  const extractStatus = run?.debug?.status ? String(run.debug.status) : null;
  const extracting = extractStatus === "pending" || extractStatus === "running";
  React.useEffect(() => {
    const st = run?.validation?.status;
    const validating = st === "queued" || st === "running";
    const running = extracting || validating;
    if (running && !pollRef.current) {
      // Poll only the run itself while extracting/validating. History doesn't
      // change mid-run, so re-fetching it every tick was pure waste.
      pollRef.current = setInterval(() => { fetchRun(true); }, 4000);
    } else if (!running && pollRef.current) {
      clearInterval(pollRef.current); pollRef.current = null;
      fetchHistory(runUrl);  // run just finished — refresh history once
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [run, extracting, fetchRun, fetchHistory, runUrl]);

  const act = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); } catch { message.error("Action failed"); } finally { setBusy(null); }
  };

  const recatalogue = (forceLive: boolean) => act("recatalogue", async () => {
    if (!run) return;
    const r = await axios.post(`${getCBase()}/runs/extract`, {
      url: run.url, model: run.model_name, force_live: forceLive,
    });
    const newId = r.data?.id;
    if (newId) {
      message.info(
        forceLive
          ? `Re-cataloguing live (ScrapingBee) — new run #${newId} queued`
          : `Re-cataloguing — new run #${newId} queued`,
      );
      runTo(newId);
    } else {
      message.error("Re-catalogue did not return a run");
    }
  });
  const validate = (forceLive: boolean) => act("validate", async () => {
    await axios.post(`${getCBase()}/runs/${id}/validate-dual`, { force_live: forceLive });
    await fetchRun(true);
    message.info(forceLive ? "Dual validation queued (live ScrapingBee)" : "Dual validation queued");
  });
  const approve = () => act("approve", async () => {
    await axios.post(`${getCBase()}/review/runs/${id}/human-review`, { status: "pass", reviewer: REVIEWER });
    await fetchRun(true);
    message.success("Approved");
  });
  const freeze = () => act("freeze", async () => {
    await axios.post(`${getRBase()}/fixtures/capture`, { run_id: Number(id), allow_unapproved: true });
    await fetchRun(true);
    message.success("Frozen as golden");
  });
  // Spot-check fix: run the self-improvement loop on just this page, reusing the
  // same heal pipeline the section auto-heal uses (a single-target manual
  // campaign). Jump to the improve view to watch it diagnose + edit.
  const fix = () => act("fix", async () => {
    if (!run) return;
    const r = await axios.post(`${getIBase()}/campaign`, {
      target_urls: [run.url], model: run.model_name, max_rounds: 3,
    });
    const newJob = r.data?.job_id;
    if (newJob) {
      message.success("Fix campaign launched — opening the heal view");
      router.push(`/content/workspace/improve?mode=manual&job=${encodeURIComponent(newJob)}`);
    } else {
      message.error("Fix did not return a job");
    }
  });

  const backHref = `/content/workspace/section?v=${encodeURIComponent(vertical)}&pt=${encodeURIComponent(pageType)}&region=${region}`;

  if (loading && !run) {
    return <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>;
  }
  if (!run) {
    return (
      <div>
        <Link href={backHref} style={{ fontSize: 12, color: "#6366f1", textDecoration: "none" }}>← Back to section</Link>
        <Empty style={{ marginTop: 60 }} description={`No run #${id}`} />
      </div>
    );
  }

  const cards = run.cards || [];
  const debugStatus = run.debug?.status ? String(run.debug.status) : null;
  const isFailish = debugStatus && !["complete", "running", "pending"].includes(debugStatus);

  return (
    <div>
      <Link href={backHref} style={{ fontSize: 12, color: "#6366f1", textDecoration: "none" }}>← Back to section</Link>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", flexWrap: "wrap", gap: 16, margin: "10px 0 18px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>Run #{run.id}</h1>
          <a href={run.url} target="_blank" rel="noreferrer" style={{ fontSize: 13, color: "#6366f1" }}>
            {urlLabel(run.url)} <ExportOutlined style={{ fontSize: 11 }} />
          </a>
        </div>
        <Space wrap>
          <Button icon={<ReloadOutlined />} onClick={() => fetchRun()}>Refresh</Button>
          <Button icon={<DatabaseOutlined />} onClick={() => setHtmlOpen(true)}>View HTML</Button>
          <Dropdown
            trigger={["click"]}
            menu={{
              items: [
                {
                  key: "s3",
                  icon: <RedoOutlined />,
                  label: "S3 first, then ScrapingBee",
                },
                {
                  key: "live",
                  icon: <ThunderboltOutlined />,
                  label: "Straight to ScrapingBee (live)",
                },
              ],
              onClick: ({ key }) => recatalogue(key === "live"),
            }}
          >
            <Button icon={<RedoOutlined />} loading={busy === "recatalogue"}>
              Re-catalogue <DownOutlined style={{ fontSize: 10 }} />
            </Button>
          </Dropdown>
          <Dropdown
            trigger={["click"]}
            menu={{
              items: [
                { key: "s3", icon: <SafetyCertificateOutlined />, label: "S3 first, then ScrapingBee" },
                { key: "live", icon: <ThunderboltOutlined />, label: "Straight to ScrapingBee (live)" },
              ],
              onClick: ({ key }) => validate(key === "live"),
            }}
          >
            <Button icon={<SafetyCertificateOutlined />} loading={busy === "validate"}>
              Validate <DownOutlined style={{ fontSize: 10 }} />
            </Button>
          </Dropdown>
          <Button icon={<CheckOutlined />} loading={busy === "approve"} onClick={approve}>Approve</Button>
          <Popconfirm
            title="Heal this page?"
            description="Runs the self-improvement agent on just this page and opens the heal view."
            onConfirm={fix}
            okText="Fix"
          >
            <Button icon={<RobotOutlined />} loading={busy === "fix"}>Fix</Button>
          </Popconfirm>
          <Popconfirm title="Freeze this run as a golden?" onConfirm={freeze} okText="Freeze">
            <Button type="primary" icon={<StarFilled />} loading={busy === "freeze"}>Freeze golden</Button>
          </Popconfirm>
        </Space>
      </div>

      <div style={{ display: "flex", gap: 28, flexWrap: "wrap", background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: "16px 20px", marginBottom: 18 }}>
        <HeaderStat label="Model">{run.model_name || "—"}</HeaderStat>
        <HeaderStat label="Cards">{run.cards_returned}</HeaderStat>
        <HeaderStat label="Contexts sent">{run.contexts_sent ?? "—"}</HeaderStat>
        <HeaderStat label="Verdict">{run.validation ? verdictTag(run.validation.verdict) : <Text type="secondary">not validated</Text>}</HeaderStat>
        <HeaderStat label="Human review">
          {run.human_review_status
            ? <Tag color={run.human_review_status === "pass" ? "success" : "warning"}>{run.human_review_status}</Tag>
            : <Text type="secondary">—</Text>}
        </HeaderStat>
        <HeaderStat label="Run at">{run.run_at ? new Date(run.run_at).toLocaleString() : "—"}</HeaderStat>
      </div>

      {(history.length > 1 || historyLoading) && (
        <div style={{ marginBottom: 18 }}>
          <div style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12, fontWeight: 700, color: "#64748b", marginBottom: 8 }}>
            <HistoryOutlined /> Page history {historyLoading && <Spin size="small" />}
          </div>
          <div style={{ display: "flex", gap: 8, overflowX: "auto", paddingBottom: 4 }}>
            {history.map((h) => {
              const current = String(h.id) === String(run.id);
              const verdict = h.validation?.verdict || null;
              const dot = verdict === "pass" ? "#15803d" : verdict === "fail" ? "#dc2626" : "#cbd5e1";
              return (
                <button
                  key={h.id}
                  onClick={() => { if (!current) runTo(h.id); }}
                  disabled={current}
                  style={{
                    flexShrink: 0, textAlign: "left", cursor: current ? "default" : "pointer",
                    background: current ? "#eef2ff" : "#fff",
                    border: `1px solid ${current ? "#6366f1" : "#e8ebf2"}`,
                    borderRadius: 10, padding: "8px 12px", minWidth: 132,
                  }}
                >
                  <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                    <span style={{ width: 8, height: 8, borderRadius: "50%", background: dot, display: "inline-block" }} />
                    <span style={{ fontSize: 13, fontWeight: 700, color: "#1e1b4b" }}>Run #{h.id}</span>
                    {current && <Tag color="processing" style={{ marginInlineEnd: 0, fontSize: 10, lineHeight: "16px" }}>current</Tag>}
                  </div>
                  <div style={{ fontSize: 11, color: "#94a3b8", marginTop: 3 }}>
                    {h.run_at ? new Date(h.run_at).toLocaleString() : "—"}
                  </div>
                  <div style={{ fontSize: 11, color: "#64748b", marginTop: 1 }}>
                    {h.cards_returned} card{h.cards_returned === 1 ? "" : "s"}
                    {h.human_review_status ? ` · ${h.human_review_status}` : ""}
                  </div>
                </button>
              );
            })}
          </div>
        </div>
      )}

      {extracting && (
        <Alert
          type="info" showIcon icon={<Spin size="small" />} style={{ marginBottom: 18 }}
          message="Cataloguing in progress"
          description={
            <span style={{ fontSize: 12 }}>
              Extracting cards for this page — this view refreshes automatically when it&apos;s done.
            </span>
          }
        />
      )}

      {isFailish && (
        <Alert
          type="warning" showIcon style={{ marginBottom: 18 }}
          message={`Extraction status: ${debugStatus}`}
          description={
            <span style={{ fontSize: 12 }}>
              {run.debug?.error ? String(run.debug.error) : "See the debug block below for details."}
            </span>
          }
        />
      )}

      <div style={{ marginBottom: 22 }}>
        <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b", marginBottom: 10 }}>
          Automated review (dual checker)
        </div>
        <div style={{ background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: 18 }}>
          <ValidationReview validation={run.validation} />
        </div>
      </div>

      <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b", marginBottom: 10 }}>
        Extracted cards ({cards.length})
      </div>
      {cards.length === 0 ? (
        <Empty description="No cards extracted for this run" />
      ) : (
        <GroupedCards cards={cards} />
      )}

      <Collapse
        style={{ marginTop: 22 }}
        items={[{
          key: "debug",
          label: <Text style={{ fontSize: 13, fontWeight: 600 }}>Debug payload</Text>,
          children: (
            <pre style={{ margin: 0, fontSize: 11, lineHeight: 1.5, overflowX: "auto", color: "#334155" }}>
              {JSON.stringify(run.debug ?? {}, null, 2)}
            </pre>
          ),
        }]}
      />

      <Drawer
        open={htmlOpen}
        onClose={() => setHtmlOpen(false)}
        width="92%"
        title={
          <Space>
            <DatabaseOutlined style={{ color: "#0891b2" }} />
            <span>Archived S3 HTML</span>
            <Text type="secondary" style={{ fontSize: 12, fontWeight: 400 }}>{urlLabel(run.url)}</Text>
          </Space>
        }
        extra={
          <Space size="middle">
            <a href={`${getCBase()}/runs/${run.id}/s3-html?download=1`} style={{ fontSize: 12 }}>
              <DownloadOutlined style={{ fontSize: 11 }} /> Download HTML
            </a>
            <a href={`${getCBase()}/runs/${run.id}/s3-html`} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
              Open in new tab <ExportOutlined style={{ fontSize: 11 }} />
            </a>
          </Space>
        }
        styles={{ body: { padding: 0 } }}
        destroyOnClose
      >
        {htmlOpen && (
          <iframe
            title={`s3-html-${run.id}`}
            src={`${getCBase()}/runs/${run.id}/s3-html`}
            style={{ width: "100%", height: "100%", border: "none" }}
            sandbox="allow-same-origin allow-popups"
          />
        )}
      </Drawer>
    </div>
  );
}

export default function RunPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <RunDetailInner />
    </Suspense>
  );
}
