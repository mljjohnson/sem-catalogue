"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card, Typography, Input, Button, Space, Switch, Table, Tag, Tooltip, message, Statistic, Row, Col, Drawer, Divider,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  PlayCircleFilled, CheckCircleFilled, CloseCircleFilled, BulbOutlined,
  LinkOutlined, ExperimentOutlined, InfoCircleOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

const MAX_URLS = 50;
const CONCURRENCY = 10;
const POLL_INTERVAL_MS = 4000;

// ─── types ───────────────────────────────────────────────────────────────────

type LoadStatus =
  | "pending"
  | "looking_up"
  | "extracting"
  | "loaded"
  | "no_products"
  | "load_failed"
  | "redirected"
  | "unreachable"
  | "validating"
  | "validated"
  | "validate_failed";

type Verdict = "pass" | "issues_found" | "fail" | null;

type ValidationIssue = {
  type?: string;
  description?: string;
  approximate_location?: string;
  card_index?: number;
  field?: string;
  expected?: string;
  got?: string;
  evidence?: string;
  issue?: string;
};

type FullValidation = {
  status?: string;
  verdict?: Verdict;
  summary?: string;
  missing_widgets?: ValidationIssue[];
  extra_cards?: ValidationIssue[];
  field_issues?: ValidationIssue[];
  confidence?: number;
  duration_ms?: number;
  model?: string;
  error?: string;
} | null;

type Row = {
  url: string;
  run_id: number | null;
  status: LoadStatus;
  reused: boolean;          // true if the run already existed and we didn't re-extract
  cards_returned: number;
  error?: string;
  // Redirect info
  redirect_status?: number;
  redirect_location?: string;
  // Unreachable info
  http_status?: number;
  // Validation summary
  verdict?: Verdict;
  missing?: number;
  extra?: number;
  field_issues?: number;
  validation_error?: string;
  // Full validation object for drawer
  validation_full?: FullValidation;
};

// ─── helpers ─────────────────────────────────────────────────────────────────

async function fetchJSON(url: string, init?: RequestInit) {
  const r = await fetch(url, init);
  if (!r.ok) {
    const detail = await r.json().catch(() => ({}));
    throw new Error(detail.detail || `HTTP ${r.status}`);
  }
  return r.json();
}

async function lookupExistingRun(url: string): Promise<any | null> {
  try {
    return await fetchJSON(`${API_BASE}/content-beta-api/runs/by-url?url=${encodeURIComponent(url)}`);
  } catch {
    return null;
  }
}

async function pollRunUntilDone(runId: number, pickStatus: (r: any) => string | undefined, timeoutMs = 5 * 60 * 1000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    await new Promise((res) => setTimeout(res, POLL_INTERVAL_MS));
    try {
      const updated = await fetchJSON(`${API_BASE}/content-beta-api/runs/${runId}`);
      const status = pickStatus(updated);
      if (status && status !== "pending" && status !== "running" && status !== "queued") {
        return updated;
      }
    } catch {
      // transient — keep polling
    }
  }
  throw new Error("timed out waiting for completion");
}

// Limited-concurrency map over an array of tasks (returns when ALL are done)
async function runWithConcurrency<T, R>(items: T[], limit: number, worker: (item: T, index: number) => Promise<R>): Promise<R[]> {
  const results: R[] = new Array(items.length);
  let next = 0;
  const runners: Promise<void>[] = [];
  for (let c = 0; c < Math.min(limit, items.length); c++) {
    runners.push((async () => {
      while (true) {
        const i = next++;
        if (i >= items.length) return;
        try {
          results[i] = await worker(items[i], i);
        } catch (e) {
          results[i] = e as R;
        }
      }
    })());
  }
  await Promise.all(runners);
  return results;
}

function summariseValidation(row: Row): { verdict: Verdict; missing: number; extra: number; field_issues: number } | null {
  if (row.verdict === undefined && row.verdict === null) return null;
  return {
    verdict: row.verdict ?? null,
    missing: row.missing ?? 0,
    extra: row.extra ?? 0,
    field_issues: row.field_issues ?? 0,
  };
}

// ─── component ───────────────────────────────────────────────────────────────

const STORAGE_KEY = "content-beta:batch-state:v1";

type PersistedState = {
  urlText: string;
  recatalogue: boolean;
  rows: Row[];
};

function loadPersisted(): PersistedState | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return null;
    return JSON.parse(raw) as PersistedState;
  } catch {
    return null;
  }
}

function savePersisted(state: PersistedState) {
  if (typeof window === "undefined") return;
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
  } catch {
    // ignore quota / serialisation errors
  }
}

export default function BatchValidatePage() {
  // IMPORTANT: don't read localStorage during state init — it causes a
  // hydration mismatch (server renders "", client renders persisted value).
  // We hydrate from localStorage in a useEffect after mount instead.
  const [urlText, setUrlText] = React.useState<string>("");
  const [recatalogue, setRecatalogue] = React.useState<boolean>(false);
  const [rows, setRows] = React.useState<Row[]>([]);
  const [hydrated, setHydrated] = React.useState(false);
  const [loading, setLoading] = React.useState(false);
  const [validating, setValidating] = React.useState(false);
  const [drawerRow, setDrawerRow] = React.useState<Row | null>(null);

  // On first client render only, pull saved state out of localStorage.
  React.useEffect(() => {
    const saved = loadPersisted();
    if (saved) {
      setUrlText(saved.urlText || "");
      setRecatalogue(!!saved.recatalogue);
      setRows(saved.rows || []);
    }
    setHydrated(true);
  }, []);

  // Persist on state change — but only after initial hydration so we don't
  // overwrite localStorage with the empty default before reading it.
  React.useEffect(() => {
    if (!hydrated) return;
    const sanitised = rows.map((r) => {
      const transient = r.status === "pending" || r.status === "looking_up" || r.status === "extracting" || r.status === "validating";
      if (transient) {
        return { ...r, status: "load_failed" as LoadStatus, error: "Interrupted before completion" };
      }
      return r;
    });
    savePersisted({ urlText, recatalogue, rows: sanitised });
  }, [urlText, recatalogue, rows, hydrated]);

  const handleClearBatch = () => {
    setUrlText("");
    setRows([]);
    if (typeof window !== "undefined") localStorage.removeItem(STORAGE_KEY);
    message.info("Batch cleared");
  };

  const setRow = React.useCallback((index: number, patch: Partial<Row>) => {
    setRows((prev) => prev.map((r, i) => (i === index ? { ...r, ...patch } : r)));
  }, []);

  // ── load (extract or reuse) ─────────────────────────────────────────────────

  const handleLoad = async () => {
    const urls = urlText
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    if (urls.length === 0) {
      message.warning("Enter at least one URL");
      return;
    }
    if (urls.length > MAX_URLS) {
      message.error(`Max ${MAX_URLS} URLs per batch (you have ${urls.length})`);
      return;
    }
    const deduped = Array.from(new Set(urls));
    setRows(deduped.map((u) => ({
      url: u, run_id: null, status: "pending", reused: false, cards_returned: 0,
    })));
    setLoading(true);

    await runWithConcurrency(deduped, CONCURRENCY, async (url, i) => {
      try {
        // 1. lookup
        setRow(i, { status: "looking_up" });
        const existing = recatalogue ? null : await lookupExistingRun(url);

        if (existing && !recatalogue) {
          setRow(i, {
            status: "loaded",
            reused: true,
            run_id: existing.id,
            cards_returned: existing.cards_returned ?? 0,
          });
          return;
        }

        // 2. extract
        setRow(i, { status: "extracting" });
        const queued = await fetchJSON(`${API_BASE}/content-beta-api/runs/extract`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ url }),
        });
        setRow(i, { run_id: queued.id });

        const finished = await pollRunUntilDone(queued.id, (r) => r?.debug?.status);
        const status = finished?.debug?.status;
        if (status === "complete") {
          setRow(i, {
            status: "loaded",
            cards_returned: finished.cards_returned ?? 0,
          });
        } else if (status === "no_data") {
          setRow(i, { status: "no_products", cards_returned: 0 });
        } else if (status === "redirected") {
          setRow(i, {
            status: "redirected",
            redirect_status: finished?.debug?.redirect_status,
            redirect_location: finished?.debug?.redirect_location,
          });
        } else if (status === "unreachable") {
          setRow(i, {
            status: "unreachable",
            http_status: finished?.debug?.http_status,
            error: finished?.debug?.error,
          });
        } else {
          setRow(i, { status: "load_failed", error: finished?.debug?.error || "extraction failed" });
        }
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        setRow(i, { status: "load_failed", error: msg });
      }
    });

    setLoading(false);
    const loadedCount = (rowsRef.current || []).filter((r) => r.status === "loaded").length;
    message.info(`Loaded ${loadedCount}/${deduped.length} URLs`);
  };

  // Keep latest rows in a ref so the final count read in handleLoad isn't stale.
  const rowsRef = React.useRef<Row[]>([]);
  React.useEffect(() => { rowsRef.current = rows; }, [rows]);

  // ── validate ────────────────────────────────────────────────────────────────

  const handleValidate = async () => {
    const targets = rows
      .map((r, i) => ({ r, i }))
      .filter(({ r }) => r.status === "loaded" && r.run_id !== null);
    if (targets.length === 0) {
      message.warning("Nothing to validate — load some URLs first");
      return;
    }
    setValidating(true);

    await runWithConcurrency(targets, CONCURRENCY, async ({ r, i }) => {
      try {
        setRow(i, { status: "validating" });
        await fetchJSON(`${API_BASE}/content-beta-api/runs/${r.run_id}/validate`, { method: "POST" });
        const finished = await pollRunUntilDone(r.run_id as number, (run) => run?.validation?.status);
        const v = finished?.validation || {};
        if (v.status === "complete") {
          setRow(i, {
            status: "validated",
            verdict: v.verdict || null,
            missing: v.missing_widgets?.length || 0,
            extra: v.extra_cards?.length || 0,
            field_issues: v.field_issues?.length || 0,
            validation_full: v,
          });
        } else {
          setRow(i, {
            status: "validate_failed",
            validation_error: v.error || "validation failed",
            validation_full: v,
          });
        }
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        setRow(i, { status: "validate_failed", validation_error: msg });
      }
    });

    setValidating(false);
  };

  // ── stats ───────────────────────────────────────────────────────────────────

  const stats = React.useMemo(() => {
    const loaded = rows.filter((r) => r.status === "loaded" || r.status === "validated" || r.status === "validate_failed" || r.status === "validating").length;
    const redirected = rows.filter((r) => r.status === "redirected").length;
    const unreachable = rows.filter((r) => r.status === "unreachable").length;
    const noProducts = rows.filter((r) => r.status === "no_products").length;
    const loadFailed = rows.filter((r) => r.status === "load_failed").length;
    const pass = rows.filter((r) => r.verdict === "pass").length;
    const issues = rows.filter((r) => r.verdict === "issues_found").length;
    const fail = rows.filter((r) => r.verdict === "fail" || r.status === "validate_failed").length;
    const reused = rows.filter((r) => r.reused).length;
    return { total: rows.length, loaded, redirected, unreachable, noProducts, loadFailed, pass, issues, fail, reused };
  }, [rows]);

  // ── table cols ──────────────────────────────────────────────────────────────

  const columns: ColumnsType<Row> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space size={4} direction="vertical" style={{ width: "100%" }}>
          <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>
            <LinkOutlined style={{ marginRight: 4 }} />
            {u.length > 80 ? u.slice(0, 80) + "…" : u}
          </a>
          {r.run_id && (
            <Link href={`/content-beta?run=${r.run_id}`} target="_blank" style={{ fontSize: 11, color: "#6366f1" }}>
              <ExperimentOutlined /> Run #{r.run_id} ↗
            </Link>
          )}
        </Space>
      ),
    },
    {
      title: "Source",
      dataIndex: "reused",
      key: "reused",
      width: 90,
      render: (reused: boolean, r) => {
        if (r.status === "pending") return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        if (r.status === "looking_up" || r.status === "extracting") return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return reused
          ? <Tag color="blue" style={{ fontSize: 10 }}>Reused</Tag>
          : <Tag color="orange" style={{ fontSize: 10 }}>Fresh</Tag>;
      },
    },
    {
      title: "Load",
      key: "load",
      width: 200,
      render: (_: any, r) => {
        if (r.status === "pending") return <Text type="secondary" style={{ fontSize: 11 }}>queued</Text>;
        if (r.status === "looking_up") return <Text style={{ fontSize: 11, color: "#6366f1" }}>looking up…</Text>;
        if (r.status === "extracting") return <Text style={{ fontSize: 11, color: "#0891b2" }}>extracting…</Text>;
        if (r.status === "redirected") return (
          <Space direction="vertical" size={2} style={{ width: "100%" }}>
            <Tag color="gold" style={{ fontSize: 11, fontWeight: 600 }}>
              {r.redirect_status || "3xx"} REDIRECT — SKIPPED
            </Tag>
            {r.redirect_location && (
              <Text type="secondary" style={{ fontSize: 10, wordBreak: "break-all" }} ellipsis={{ tooltip: r.redirect_location }}>
                → {r.redirect_location.length > 60 ? r.redirect_location.slice(0, 60) + "…" : r.redirect_location}
              </Text>
            )}
          </Space>
        );
        if (r.status === "unreachable") return (
          <Tag color="volcano" style={{ fontSize: 11, fontWeight: 600 }}>
            {r.http_status || "4xx"} UNREACHABLE
          </Tag>
        );
        if (r.status === "no_products") return (
          <Tag style={{ fontSize: 10, background: "#f1f5f9", borderColor: "#cbd5e1", color: "#475569" }}>
            No products on page
          </Tag>
        );
        if (r.status === "load_failed") return (
          <Space size={4}>
            <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Failed</Tag>
            <Text type="secondary" style={{ fontSize: 10 }} ellipsis={{ tooltip: r.error }}>
              {r.error && r.error.length > 50 ? r.error.slice(0, 50) + "…" : r.error}
            </Text>
          </Space>
        );
        return <Tag color="green" style={{ fontSize: 10 }}><CheckCircleFilled /> {r.cards_returned} cards</Tag>;
      },
    },
    {
      title: "Validation",
      key: "validation",
      width: 220,
      render: (_: any, r) => {
        if (r.status === "validating") return <Text style={{ fontSize: 11, color: "#7c3aed" }}>validating…</Text>;
        if (r.status === "validate_failed") return (
          <Space size={4}>
            <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Failed</Tag>
            <Text type="secondary" style={{ fontSize: 10 }} ellipsis={{ tooltip: r.validation_error }}>
              {r.validation_error && r.validation_error.length > 50 ? r.validation_error.slice(0, 50) + "…" : r.validation_error}
            </Text>
          </Space>
        );
        if (r.verdict === "pass") return <Tag color="green" style={{ fontSize: 10 }}><CheckCircleFilled /> Pass</Tag>;
        if (r.verdict === "issues_found") {
          const total = (r.missing ?? 0) + (r.extra ?? 0) + (r.field_issues ?? 0);
          return (
            <Space size={4}>
              <Tag color="orange" style={{ fontSize: 10 }}><BulbOutlined /> {total} issues</Tag>
              <Text type="secondary" style={{ fontSize: 10 }}>
                {r.missing ? `${r.missing} missing` : ""}
                {r.missing && r.extra ? " · " : ""}
                {r.extra ? `${r.extra} extra` : ""}
                {(r.missing || r.extra) && r.field_issues ? " · " : ""}
                {r.field_issues ? `${r.field_issues} field` : ""}
              </Text>
            </Space>
          );
        }
        if (r.verdict === "fail") return <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Fail</Tag>;
        return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
      },
    },
    {
      title: "",
      key: "details",
      width: 60,
      render: (_: any, r) => {
        if (r.status === "pending" || r.status === "looking_up" || r.status === "extracting" || r.status === "validating") return null;
        return (
          <Button
            size="small"
            type="link"
            icon={<InfoCircleOutlined />}
            onClick={(e) => { e.stopPropagation(); setDrawerRow(r); }}
          >
            Details
          </Button>
        );
      },
    },
  ];

  // ─────────────────────────────────────────────────────────────────────────────

  return (
    <div style={{ maxWidth: 1280, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="batch" />

      <Title level={3} style={{ margin: 0 }}>Batch validate</Title>
      <Text type="secondary">Paste up to {MAX_URLS} URLs, load them (extract if needed), then validate against screenshots.</Text>
      <div className="title-accent" style={{ marginTop: 8, marginBottom: 24 }} />

      {/* Input card */}
      <Card size="small" style={{ marginBottom: 16 }} styles={{ body: { padding: "14px 18px" } }}>
        <Input.TextArea
          rows={6}
          placeholder={"https://www.forbes.com/advisor/...\nhttps://www.forbes.com/health/...\n(one URL per line, max " + MAX_URLS + ")"}
          value={urlText}
          onChange={(e) => setUrlText(e.target.value)}
          disabled={loading || validating}
        />
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginTop: 12, flexWrap: "wrap", gap: 12 }}>
          <Space size={12}>
            <Space size={6} align="center">
              <Switch checked={recatalogue} onChange={setRecatalogue} disabled={loading || validating} size="small" />
              <Text style={{ fontSize: 12 }}>Re-catalogue already-catalogued pages</Text>
            </Space>
            {!recatalogue && (
              <Text type="secondary" style={{ fontSize: 11 }}>(existing runs with cards will be reused)</Text>
            )}
          </Space>
          <Space>
            <Button
              type="primary"
              className="gradient-btn"
              icon={<PlayCircleFilled />}
              loading={loading}
              disabled={validating}
              onClick={handleLoad}
            >
              {loading ? "Loading…" : "Load URLs"}
            </Button>
            <Button
              icon={<CheckCircleFilled />}
              loading={validating}
              disabled={loading || stats.loaded === 0}
              onClick={handleValidate}
            >
              {validating ? "Validating…" : "Validate"}
            </Button>
            <Button
              danger
              disabled={loading || validating || rows.length === 0}
              onClick={handleClearBatch}
            >
              Clear batch
            </Button>
          </Space>
        </div>
      </Card>

      {/* Summary */}
      {rows.length > 0 && (
        <Card size="small" style={{ marginBottom: 16 }} styles={{ body: { padding: "14px 18px" } }}>
          <Row gutter={[16, 12]}>
            <Col span={3}><Statistic title="Total" value={stats.total} valueStyle={{ fontSize: 18 }} /></Col>
            <Col span={3}><Statistic title="Loaded" value={stats.loaded} valueStyle={{ fontSize: 18, color: "#16a34a" }} /></Col>
            <Col span={3}><Statistic title="Reused" value={stats.reused} valueStyle={{ fontSize: 18, color: "#2563eb" }} /></Col>
            <Col span={3}><Statistic title="No products" value={stats.noProducts} valueStyle={{ fontSize: 18, color: "#64748b" }} /></Col>
            <Col span={3}><Statistic title="Redirects" value={stats.redirected} valueStyle={{ fontSize: 18, color: "#b45309" }} /></Col>
            <Col span={3}><Statistic title="Unreachable" value={stats.unreachable} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
            <Col span={3}><Statistic title="Load failed" value={stats.loadFailed} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
            <Col span={3}><Statistic title="Pass" value={stats.pass} valueStyle={{ fontSize: 18, color: "#16a34a" }} /></Col>
            <Col span={3}><Statistic title="Issues" value={stats.issues} valueStyle={{ fontSize: 18, color: "#d97706" }} /></Col>
            <Col span={3}><Statistic title="Fail" value={stats.fail} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
          </Row>
        </Card>
      )}

      {/* Table */}
      {rows.length > 0 && (
        <Card size="small" styles={{ body: { padding: 0 } }}>
          <style>{`
            .batch-row-redirected td { background: #fffbeb !important; }
            .batch-row-unreachable td { background: #fff1f0 !important; }
            .batch-row-load-failed td { background: #fef2f2 !important; }
          `}</style>
          <Table<Row>
            dataSource={rows}
            columns={columns}
            rowKey={(r) => r.url}
            pagination={false}
            size="small"
            rowClassName={(r) => {
              if (r.status === "redirected") return "batch-row-redirected";
              if (r.status === "unreachable") return "batch-row-unreachable";
              if (r.status === "load_failed") return "batch-row-load-failed";
              return "";
            }}
            onRow={(record) => ({
              onClick: () => {
                if (record.status === "pending" || record.status === "looking_up" || record.status === "extracting" || record.status === "validating") return;
                setDrawerRow(record);
              },
              style: { cursor: "pointer" },
            })}
          />
        </Card>
      )}

      <DetailsDrawer row={drawerRow} onClose={() => setDrawerRow(null)} />
    </div>
  );
}

// ─── details drawer ─────────────────────────────────────────────────────────

function DetailsDrawer({ row, onClose }: { row: Row | null; onClose: () => void }) {
  if (!row) return null;
  const v = row.validation_full;

  return (
    <Drawer
      open={!!row}
      onClose={onClose}
      title={
        <Space size={8}>
          <Text strong style={{ fontSize: 14 }}>Run details</Text>
          {row.run_id && (
            <a href={`/catalogue/content-beta/runs?run=${row.run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11 }}>
              <ExperimentOutlined /> Open full run #{row.run_id} ↗
            </a>
          )}
        </Space>
      }
      width={620}
    >
      <Space direction="vertical" size={12} style={{ width: "100%" }}>
        <Card size="small" styles={{ body: { padding: "10px 14px" } }}>
          <Text type="secondary" style={{ fontSize: 11 }}>URL</Text>
          <div style={{ wordBreak: "break-all", marginTop: 2 }}>
            <a href={row.url} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
              <LinkOutlined /> {row.url}
            </a>
          </div>
        </Card>

        {/* Extraction section */}
        <Card size="small" title="Extraction" styles={{ body: { padding: "10px 14px" } }}>
          <Space direction="vertical" size={6} style={{ width: "100%" }}>
            <div>
              <Text type="secondary" style={{ fontSize: 11 }}>Status: </Text>
              {row.status === "redirected" ? (
                <Tag color="gold" style={{ fontWeight: 600 }}>{row.redirect_status || "3xx"} REDIRECT — SKIPPED</Tag>
              ) : row.status === "unreachable" ? (
                <Tag color="volcano" style={{ fontWeight: 600 }}>{row.http_status || "4xx"} UNREACHABLE</Tag>
              ) : row.status === "no_products" ? (
                <Tag>No products on page</Tag>
              ) : row.status === "load_failed" ? (
                <Tag color="red"><CloseCircleFilled /> Failed</Tag>
              ) : (
                <Tag color="green"><CheckCircleFilled /> {row.cards_returned} cards · {row.reused ? "reused" : "freshly extracted"}</Tag>
              )}
            </div>
            {row.status === "redirected" && row.redirect_location && (
              <div>
                <Text type="secondary" style={{ fontSize: 11 }}>Redirects to: </Text>
                <Text style={{ fontSize: 12, wordBreak: "break-all" }}>{row.redirect_location}</Text>
              </div>
            )}
            {row.error && (
              <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 6, padding: 8 }}>
                <Text type="secondary" style={{ fontSize: 11 }}>Error</Text>
                <div style={{ fontSize: 12, color: "#b91c1c", whiteSpace: "pre-wrap", wordBreak: "break-word", marginTop: 2 }}>
                  {row.error}
                </div>
              </div>
            )}
          </Space>
        </Card>

        {/* Validation section */}
        {(v || row.validation_error) && (
          <Card size="small" title="Validation" styles={{ body: { padding: "10px 14px" } }}>
            <Space direction="vertical" size={8} style={{ width: "100%" }}>
              <div>
                <Text type="secondary" style={{ fontSize: 11 }}>Verdict: </Text>
                {v?.verdict === "pass" ? <Tag color="green"><CheckCircleFilled /> Pass</Tag>
                 : v?.verdict === "issues_found" ? <Tag color="orange"><BulbOutlined /> Issues found</Tag>
                 : v?.verdict === "fail" ? <Tag color="red"><CloseCircleFilled /> Fail</Tag>
                 : <Tag color="red">Failed to validate</Tag>}
                {v?.confidence !== undefined && (
                  <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                    confidence {Math.round((v.confidence || 0) * 100)}%
                  </Text>
                )}
                {v?.duration_ms && (
                  <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                    · {(v.duration_ms / 1000).toFixed(1)}s
                  </Text>
                )}
              </div>

              {v?.summary && (
                <div style={{ background: "#f8fafc", border: "1px solid #e2e8f0", borderRadius: 6, padding: 8 }}>
                  <Text style={{ fontSize: 12 }}>{v.summary}</Text>
                </div>
              )}

              {row.validation_error && (
                <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 6, padding: 8 }}>
                  <Text type="secondary" style={{ fontSize: 11 }}>Error</Text>
                  <div style={{ fontSize: 12, color: "#b91c1c", whiteSpace: "pre-wrap", wordBreak: "break-word", marginTop: 2 }}>
                    {row.validation_error}
                  </div>
                </div>
              )}

              {(v?.missing_widgets?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Missing widgets ({v?.missing_widgets?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.missing_widgets?.map((m, idx) => (
                      <div key={`m-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <div style={{ fontSize: 11 }}>
                          <Tag style={{ fontSize: 10 }}>{m.type}</Tag>
                          <Text style={{ fontSize: 12 }}>{m.description}</Text>
                        </div>
                        {m.approximate_location && (
                          <Text type="secondary" style={{ fontSize: 11 }}>Location: {m.approximate_location}</Text>
                        )}
                      </div>
                    ))}
                  </Space>
                </div>
              )}

              {(v?.extra_cards?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Extra cards ({v?.extra_cards?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.extra_cards?.map((m, idx) => (
                      <div key={`e-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <Tag style={{ fontSize: 10 }}>card #{m.card_index}</Tag>
                        <Text style={{ fontSize: 12 }}>{m.issue}</Text>
                      </div>
                    ))}
                  </Space>
                </div>
              )}

              {(v?.field_issues?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Field issues ({v?.field_issues?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.field_issues?.map((m, idx) => (
                      <div key={`f-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <div>
                          <Tag style={{ fontSize: 10 }}>card #{m.card_index}</Tag>
                          <Text style={{ fontSize: 12, fontWeight: 600 }}>{m.field}</Text>
                        </div>
                        <div style={{ fontSize: 12, marginTop: 4 }}>
                          <Text type="danger" style={{ fontSize: 12 }}>got: {m.got}</Text>
                          <Text type="secondary" style={{ fontSize: 12, margin: "0 6px" }}>·</Text>
                          <Text type="success" style={{ fontSize: 12 }}>expected: {m.expected}</Text>
                        </div>
                        {m.evidence && <Text type="secondary" style={{ fontSize: 11 }}>{m.evidence}</Text>}
                      </div>
                    ))}
                  </Space>
                </div>
              )}
            </Space>
          </Card>
        )}
      </Space>
    </Drawer>
  );
}
