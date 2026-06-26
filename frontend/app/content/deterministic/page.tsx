"use client";

// Deterministic extraction — the "no-LLM" experiment.
//
// This page is a PARALLEL surface to /content/runs. It catalogues pasted
// URLs through the deterministic extractor (extract_deterministic.py, no OpenAI
// call) and renders the resulting cards with the SAME GroupedCards renderer the
// LLM runs use. For each URL it also pulls the most recent LLM run and shows a
// side-by-side count comparison so you can eyeball where the heuristic pipeline
// agrees with / diverges from the model.
//
// Everything routes through the existing content-api with engine=
// "deterministic"; runs are tagged in debug.engine so they stay separate from
// the LLM runs.

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card, Typography, Input, Button, Space, Tag, Collapse, ConfigProvider,
  message, Tooltip, Empty, Alert, Spin,
} from "antd";
import axios from "axios";
import {
  ThunderboltOutlined, RobotOutlined, ReloadOutlined, ClockCircleOutlined,
  AppstoreOutlined,
} from "@ant-design/icons";
import { GroupedCards, cardsByType, type Card_ } from "../cardsTable";
import { NavBar } from "../page";

const { Text, Title, Paragraph } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const BETA = `${API_BASE}/content-api`;

// ─── types ────────────────────────────────────────────────────────────────────

type RunStatus = {
  id: number;
  url: string;
  status: string;
  cards_returned: number;
  error?: string | null;
  finished_at?: string | null;
};

type FullRun = {
  id: number;
  url: string;
  cards: Card_[];
  debug: Record<string, unknown>;
  model_name: string | null;
  run_at: string | null;
};

const TERMINAL = new Set(["complete", "no_data", "failed", "redirected", "unreachable"]);

const WIDGET_ORDER = [
  "product_card", "table_widget", "carousel_card", "fpo",
  "credit_card_fpo", "cta_builder", "header_cta", "sticky_header",
];

// ─── helpers ──────────────────────────────────────────────────────────────────

function urlLabel(url: string): string {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch {
    return url;
  }
}

function typeCounts(cards: Card_[]): Record<string, number> {
  const grouped = cardsByType(cards || []);
  const out: Record<string, number> = {};
  for (const [t, arr] of Object.entries(grouped)) out[t] = arr.length;
  return out;
}

const STATUS_CFG: Record<string, { color: string; label: string }> = {
  pending: { color: "default", label: "Queued" },
  running: { color: "processing", label: "Running" },
  complete: { color: "success", label: "Complete" },
  no_data: { color: "warning", label: "No Products" },
  failed: { color: "error", label: "Failed" },
  redirected: { color: "warning", label: "Redirected" },
  unreachable: { color: "error", label: "Unreachable" },
};

// Side-by-side per-widget-type count comparison between the deterministic run
// and the latest LLM run for the same URL.
function CompareCounts({ det, llm }: { det: Card_[]; llm: Card_[] | null }) {
  const detC = typeCounts(det);
  const llmC = llm ? typeCounts(llm) : {};
  const allTypes = Array.from(
    new Set([...WIDGET_ORDER, ...Object.keys(detC), ...Object.keys(llmC)]),
  ).filter((t) => detC[t] || llmC[t]);

  if (allTypes.length === 0) return <Text type="secondary">No cards on either side.</Text>;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
      <div style={{ display: "grid", gridTemplateColumns: "1fr 70px 70px", gap: 8, fontSize: 11, fontWeight: 600, color: "#64748b" }}>
        <span>Widget type</span>
        <span style={{ textAlign: "center" }}><ThunderboltOutlined /> Det</span>
        <span style={{ textAlign: "center" }}><RobotOutlined /> LLM</span>
      </div>
      {allTypes.map((t) => {
        const d = detC[t] || 0;
        const l = llmC[t] || 0;
        const diff = d !== l;
        return (
          <div
            key={t}
            style={{
              display: "grid", gridTemplateColumns: "1fr 70px 70px", gap: 8,
              fontSize: 12, padding: "2px 0",
              background: diff ? "#fff7ed" : "transparent", borderRadius: 4,
            }}
          >
            <span>{t}</span>
            <span style={{ textAlign: "center", fontWeight: diff ? 700 : 400 }}>{d}</span>
            <span style={{ textAlign: "center", fontWeight: diff ? 700 : 400, color: llm ? undefined : "#cbd5e1" }}>
              {llm ? l : "—"}
            </span>
          </div>
        );
      })}
    </div>
  );
}

// ─── main page ────────────────────────────────────────────────────────────────

export default function DeterministicPage() {
  const [urlText, setUrlText] = React.useState("");
  const [submitting, setSubmitting] = React.useState(false);
  const [statuses, setStatuses] = React.useState<Record<number, RunStatus>>({});
  const [runIds, setRunIds] = React.useState<number[]>([]);
  const [fullRuns, setFullRuns] = React.useState<Record<number, FullRun>>({});
  const [llmRuns, setLlmRuns] = React.useState<Record<string, FullRun | null>>({});
  const pollRef = React.useRef<ReturnType<typeof setInterval> | null>(null);

  const fetchedFull = React.useRef<Set<number>>(new Set());
  const fetchedLlm = React.useRef<Set<string>>(new Set());

  const stopPolling = React.useCallback(() => {
    if (pollRef.current) {
      clearInterval(pollRef.current);
      pollRef.current = null;
    }
  }, []);

  React.useEffect(() => () => stopPolling(), [stopPolling]);

  // Pull the full card payload for a finished deterministic run, plus the latest
  // LLM run for the same URL (for the comparison panel). Each fetched once.
  const hydrate = React.useCallback(async (st: RunStatus) => {
    if (st.status === "complete" && !fetchedFull.current.has(st.id)) {
      fetchedFull.current.add(st.id);
      try {
        const r = await axios.get<FullRun>(`${BETA}/runs/${st.id}`);
        setFullRuns((m) => ({ ...m, [st.id]: r.data }));
      } catch {
        fetchedFull.current.delete(st.id);
      }
    }
    if (TERMINAL.has(st.status) && !fetchedLlm.current.has(st.url)) {
      fetchedLlm.current.add(st.url);
      try {
        const r = await axios.get<FullRun>(`${BETA}/runs/by-url`, {
          params: { url: st.url, engine: "llm" },
        });
        setLlmRuns((m) => ({ ...m, [st.url]: r.data }));
      } catch {
        // 404 = no LLM run for this URL yet; record null so the UI stops waiting.
        setLlmRuns((m) => ({ ...m, [st.url]: null }));
      }
    }
  }, []);

  const poll = React.useCallback(async (ids: number[]) => {
    if (ids.length === 0) return;
    try {
      const r = await axios.get<{ runs: RunStatus[] }>(`${BETA}/runs/by-ids`, {
        params: { ids: ids.join(",") },
      });
      const next: Record<number, RunStatus> = {};
      for (const run of r.data.runs) next[run.id] = run;
      setStatuses((prev) => ({ ...prev, ...next }));
      for (const run of r.data.runs) void hydrate(run);
      const allDone = r.data.runs.length > 0 && r.data.runs.every((x: RunStatus) => TERMINAL.has(x.status));
      if (allDone) stopPolling();
    } catch {
      /* transient — keep polling */
    }
  }, [hydrate, stopPolling]);

  const catalogue = React.useCallback(async () => {
    const urls = urlText
      .split("\n")
      .map((u) => u.trim())
      .filter(Boolean);
    if (urls.length === 0) {
      message.warning("Paste at least one URL.");
      return;
    }
    if (urls.length > 200) {
      message.warning("Max 200 URLs per run.");
      return;
    }
    setSubmitting(true);
    stopPolling();
    // Reset prior results for a clean run.
    setStatuses({});
    setFullRuns({});
    setLlmRuns({});
    fetchedFull.current = new Set();
    fetchedLlm.current = new Set();
    try {
      const r = await axios.post<{ queued: number; runs: { id: number; url: string }[] }>(
        `${BETA}/todo/catalogue`,
        { urls, engine: "deterministic", concurrency: 10 },
      );
      const ids = (r.data.runs || []).map((x: { id: number; url: string }) => x.id);
      setRunIds(ids);
      const seed: Record<number, RunStatus> = {};
      for (const run of r.data.runs || []) {
        seed[run.id] = { id: run.id, url: run.url, status: "pending", cards_returned: 0 };
      }
      setStatuses(seed);
      message.success(`Queued ${ids.length} URL(s) for deterministic cataloguing.`);
      // Kick an immediate poll, then every 2.5s (deterministic runs are fast).
      void poll(ids);
      pollRef.current = setInterval(() => void poll(ids), 2500);
    } catch {
      message.error("Failed to queue cataloguing.");
    } finally {
      setSubmitting(false);
    }
  }, [urlText, poll, stopPolling]);

  const ordered = runIds.map((id) => statuses[id]).filter(Boolean) as RunStatus[];
  const doneCount = ordered.filter((s) => TERMINAL.has(s.status)).length;
  const busy = ordered.length > 0 && doneCount < ordered.length;

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="deterministic" />

        <div style={{ marginBottom: 12, display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 16, flexWrap: "wrap" }}>
          <div>
            <Title level={3} style={{ margin: 0 }}>
              <ThunderboltOutlined style={{ color: "#7c3aed", marginRight: 8 }} />
              Deterministic extraction
            </Title>
            <Text type="secondary">
              Catalogue pages with the no-LLM heuristic extractor and compare against the latest model run.
            </Text>
            <div className="title-accent" style={{ marginTop: 8 }} />
          </div>
          <a href="/catalogue/content/workspace-det">
            <Button icon={<AppstoreOutlined />}>Section workspace</Button>
          </a>
        </div>

        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 16 }}
          message="Experiment: same component gathering, no model call"
          description={
            <span style={{ fontSize: 12 }}>
              These runs reuse the exact DOM component-gathering machinery as the LLM pipeline
              (gather_product_contexts + synthesis/collapse/dedupe), but derive every card field
              deterministically — no OpenAI call. Runs are tagged <code>engine=deterministic</code> and
              kept separate from model runs. The compare panel pulls the most recent LLM run for each URL.
            </span>
          }
        />

        <Card size="small" className="elevate" style={{ marginBottom: 16 }}>
          <Space direction="vertical" style={{ width: "100%" }} size={10}>
            <Input.TextArea
              value={urlText}
              onChange={(e) => setUrlText(e.target.value)}
              placeholder={"https://www.forbes.com/advisor/...\nhttps://www.forbes.com/advisor/..."}
              autoSize={{ minRows: 4, maxRows: 12 }}
              style={{ fontFamily: "monospace", fontSize: 12 }}
            />
            <Space>
              <Button
                type="primary"
                icon={<ThunderboltOutlined />}
                loading={submitting}
                onClick={catalogue}
              >
                Catalogue deterministically
              </Button>
              {busy && (
                <Text type="secondary" style={{ fontSize: 12 }}>
                  <Spin size="small" style={{ marginRight: 6 }} />
                  {doneCount}/{ordered.length} done
                </Text>
              )}
              {ordered.length > 0 && !busy && (
                <Text type="secondary" style={{ fontSize: 12 }}>
                  {doneCount}/{ordered.length} complete
                </Text>
              )}
            </Space>
          </Space>
        </Card>

        {ordered.length === 0 ? (
          <Empty description="Paste Forbes URLs above and run the deterministic extractor." />
        ) : (
          <Collapse
            defaultActiveKey={[]}
            items={ordered.map((st) => {
              const cfg = STATUS_CFG[st.status] || { color: "default", label: st.status };
              const full = fullRuns[st.id];
              const llm = llmRuns[st.url];
              const detCards = full?.cards || [];
              const detMs = (full?.debug?.duration_ms as number | undefined) ?? undefined;
              return {
                key: String(st.id),
                label: (
                  <Space wrap size={8}>
                    <Tag color={cfg.color}>{cfg.label}</Tag>
                    <Text style={{ fontSize: 13 }}>{urlLabel(st.url)}</Text>
                    {st.status === "complete" && (
                      <Tag color="purple" style={{ fontSize: 11 }}>
                        {st.cards_returned} cards
                      </Tag>
                    )}
                    {typeof detMs === "number" && (
                      <Tooltip title="Deterministic extraction wall time (no LLM call)">
                        <Tag style={{ fontSize: 10 }} icon={<ClockCircleOutlined />}>
                          {detMs} ms
                        </Tag>
                      </Tooltip>
                    )}
                    {st.error && <Text type="danger" style={{ fontSize: 11 }}>{st.error}</Text>}
                  </Space>
                ),
                children: (
                  <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
                    {st.status !== "complete" ? (
                      <Text type="secondary">
                        {st.status === "no_data"
                          ? "No data-ecom-product nodes found on this page."
                          : st.error || "No cards to show for this run."}
                      </Text>
                    ) : (
                      <>
                        <Card
                          size="small"
                          title={
                            <span style={{ fontSize: 12 }}>
                              Count comparison
                              {llm ? (
                                <a
                                  href={`/catalogue/content/runs?run=${llm.id}`}
                                  target="_blank"
                                  rel="noreferrer"
                                  style={{ marginLeft: 8, fontSize: 11, color: "#6366f1" }}
                                >
                                  <RobotOutlined /> LLM run #{llm.id} ↗
                                </a>
                              ) : (
                                <Text type="secondary" style={{ marginLeft: 8, fontSize: 11 }}>
                                  {llm === null ? "no LLM run for this URL yet" : "loading LLM run…"}
                                </Text>
                              )}
                            </span>
                          }
                          style={{ maxWidth: 460 }}
                        >
                          <CompareCounts det={detCards} llm={llm ? llm.cards : null} />
                        </Card>

                        {full ? (
                          <GroupedCards cards={detCards} />
                        ) : (
                          <Spin />
                        )}
                      </>
                    )}
                  </div>
                ),
              };
            })}
          />
        )}
      </div>
    </ConfigProvider>
  );
}
