"use client";

import React, { Suspense } from "react";
import Link from "next/link";
import { useSearchParams, useRouter } from "next/navigation";
import axios from "axios";
import {
  Button, Space, Tag, Spin, Empty, Collapse, App, Typography, Alert, Drawer, Dropdown,
  Modal, Input, Select,
} from "antd";
import {
  ReloadOutlined, ExportOutlined, RedoOutlined, HistoryOutlined,
  DatabaseOutlined, ThunderboltOutlined, DownOutlined, FlagOutlined,
  CheckCircleOutlined, CheckCircleFilled, DownloadOutlined,
} from "@ant-design/icons";
import { getCBase, getWBase, urlLabel } from "../../workspace/shared";
import { GroupedCards, Card_, cardsByType } from "../../cardsTable";

const { Text } = Typography;

// Full per-run report for the deterministic workspace — the real page view the
// user asked for (not just the section side-panel drawer). Mirrors the LLM
// workspace run page but strips every LLM-only affordance: no dual validation,
// no human-review/approve, no golden freeze, no agent self-heal. Re-catalogue
// stays, hardwired to the deterministic engine.
type RunDetail = {
  id: number;
  url: string;
  run_at: string | null;
  model_name: string | null;
  engine: string | null;
  contexts_sent: number | null;
  cards_returned: number;
  cards: Card_[];
  debug: Record<string, unknown> | null;
  human_review_status: string | null;
  human_reviewed_by: string | null;
  human_reviewed_at: string | null;
};

type RunSummary = {
  id: number;
  run_at: string | null;
  cards_returned: number;
  model_name: string | null;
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

  // Issue bucket: flag a component (or the whole page) with a short comment.
  const [flagOpen, setFlagOpen] = React.useState(false);
  const [flagCardType, setFlagCardType] = React.useState<string | null>(null);
  const [flagLabel, setFlagLabel] = React.useState<string>("");
  const [flagComment, setFlagComment] = React.useState("");
  const [flagSaving, setFlagSaving] = React.useState(false);
  const [issueCount, setIssueCount] = React.useState(0);

  const runTo = React.useCallback((newId: number | string) => {
    const params = new URLSearchParams({
      id: String(newId), v: vertical, pt: pageType, region,
    });
    router.push(`/content/workspace-det/run?${params.toString()}`);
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

  // Page history: all prior deterministic runs for this URL, newest-first.
  const runUrl = run?.url || "";
  const fetchHistory = React.useCallback(async (url: string) => {
    if (!url) return;
    setHistoryLoading(true);
    try {
      const r = await axios.get(`${getCBase()}/runs`, { params: { url, limit: 50, engine: "deterministic", slim: 1 } });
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

  // Poll while the extraction is still running (a freshly re-catalogued run lands
  // here as pending/running with no cards yet).
  const extractStatus = run?.debug?.status ? String(run.debug.status) : null;
  const extracting = extractStatus === "pending" || extractStatus === "running";
  React.useEffect(() => {
    if (extracting && !pollRef.current) {
      // Poll only the run itself while extracting. History doesn't change during
      // a single extraction, so re-fetching it every tick was pure waste.
      pollRef.current = setInterval(() => { fetchRun(true); }, 4000);
    } else if (!extracting && pollRef.current) {
      clearInterval(pollRef.current); pollRef.current = null;
      fetchHistory(runUrl);  // extraction just finished — refresh history once
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null; } };
  }, [extracting, fetchRun, fetchHistory, runUrl]);

  const act = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); } catch { message.error("Action failed"); } finally { setBusy(null); }
  };

  const recatalogue = (forceLive: boolean) => act("recatalogue", async () => {
    if (!run) return;
    const r = await axios.post(`${getCBase()}/runs/extract`, {
      url: run.url, engine: "deterministic", force_live: forceLive,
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

  // Human approval. The deterministic engine never validates, so a person eyeballs
  // a catalogued page and marks it pass. Reuses the engine-agnostic human-review
  // endpoint (human_review_status="pass"); "clear" un-approves.
  const approved = run?.human_review_status === "pass";
  const setApproval = (pass: boolean) => act("approve", async () => {
    if (!run) return;
    await axios.post(`${getCBase()}/review/runs/${run.id}/human-review`, {
      status: pass ? "pass" : "clear",
    });
    message.success(pass ? "Approved" : "Approval cleared");
    fetchRun(true);
  });

  // Open-issue count for this run, shown on the bucket link.
  const refreshIssueCount = React.useCallback(async () => {
    if (!id) return;
    try {
      const r = await axios.get(`${getWBase()}/issues`, { params: { status: "open", engine: "deterministic" } });
      const mine = (r.data?.issues || []).filter(
        (it: { run_id: number | null }) => String(it.run_id ?? "") === String(id),
      );
      setIssueCount(mine.length);
    } catch {
      /* non-fatal */
    }
  }, [id]);

  React.useEffect(() => { refreshIssueCount(); }, [refreshIssueCount]);

  const openFlag = (cardType: string | null, label: string) => {
    setFlagCardType(cardType);
    setFlagLabel(label);
    setFlagComment("");
    setFlagOpen(true);
  };

  const submitFlag = async () => {
    if (!run || !flagComment.trim()) return;
    setFlagSaving(true);
    try {
      await axios.post(`${getWBase()}/issues`, {
        run_id: run.id,
        url: run.url,
        vertical: vertical || null,
        page_type: pageType || null,
        region: region || null,
        engine: "deterministic",
        card_type: flagCardType,
        component_label: flagLabel || (flagCardType ? flagCardType : "Whole page"),
        comment: flagComment.trim(),
      });
      message.success("Added to issue bucket");
      setFlagOpen(false);
      refreshIssueCount();
    } catch {
      message.error("Failed to add issue");
    } finally {
      setFlagSaving(false);
    }
  };

  const backHref = `/content/workspace-det/section?v=${encodeURIComponent(vertical)}&pt=${encodeURIComponent(pageType)}&region=${region}`;

  if (loading && !run) {
    return <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>;
  }
  if (!run) {
    return (
      <div>
        <Link href={backHref} style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>← Back to section</Link>
        <Empty style={{ marginTop: 60 }} description={`No run #${id}`} />
      </div>
    );
  }

  const cards = run.cards || [];
  const debugStatus = run.debug?.status ? String(run.debug.status) : null;
  // "no_data" is a clean outcome (page fetched fine, just nothing to catalogue),
  // not an error — render it as a neutral note, not the warning banner.
  const isNoProducts = debugStatus === "no_data";
  const isFailish = debugStatus && !["complete", "running", "pending", "no_data"].includes(debugStatus);

  return (
    <div>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 12 }}>
        <Link href={backHref} style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>← Back to section</Link>
        <Link href="/content/workspace-det/issues" style={{ fontSize: 12, color: "#dc2626", textDecoration: "none" }}>
          <FlagOutlined /> Issue bucket{issueCount > 0 ? ` (${issueCount} on this run)` : ""}
        </Link>
      </div>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", flexWrap: "wrap", gap: 16, margin: "10px 0 18px" }}>
        <div>
          <Space size={10} align="center">
            <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>Run #{run.id}</h1>
            <Tag color="purple" style={{ marginInlineEnd: 0 }}>deterministic</Tag>
            {approved && (
              <Tag color="cyan" icon={<CheckCircleFilled />} style={{ marginInlineEnd: 0 }}>
                Approved
              </Tag>
            )}
          </Space>
          {approved && run.human_reviewed_at && (
            <div style={{ fontSize: 11, color: "#0f766e", marginTop: 2 }}>
              Approved{run.human_reviewed_by ? ` by ${run.human_reviewed_by}` : ""} · {new Date(run.human_reviewed_at).toLocaleString()}
            </div>
          )}
          <div>
            <a href={run.url} target="_blank" rel="noreferrer" style={{ fontSize: 13, color: "#7c3aed" }}>
              {urlLabel(run.url)} <ExportOutlined style={{ fontSize: 11 }} />
            </a>
          </div>
        </div>
        <Space wrap>
          <Button icon={<ReloadOutlined />} onClick={() => fetchRun()}>Refresh</Button>
          {approved ? (
            <Button
              icon={<CheckCircleFilled />}
              loading={busy === "approve"}
              onClick={() => setApproval(false)}
              style={{ borderColor: "#0f766e", color: "#0f766e" }}
            >
              Unapprove
            </Button>
          ) : (
            <Button
              type="primary"
              icon={<CheckCircleOutlined />}
              loading={busy === "approve"}
              onClick={() => setApproval(true)}
              style={{ background: "#0f766e", borderColor: "#0f766e" }}
            >
              Approve
            </Button>
          )}
          <Button danger icon={<FlagOutlined />} onClick={() => openFlag(null, "Whole page")}>
            Flag page
          </Button>
          <Button icon={<DatabaseOutlined />} onClick={() => setHtmlOpen(true)}>View HTML</Button>
          <Dropdown
            trigger={["click"]}
            menu={{
              items: [
                { key: "s3", icon: <RedoOutlined />, label: "S3 first, then ScrapingBee" },
                { key: "live", icon: <ThunderboltOutlined />, label: "Straight to ScrapingBee (live)" },
              ],
              onClick: ({ key }) => recatalogue(key === "live"),
            }}
          >
            <Button type="primary" icon={<RedoOutlined />} loading={busy === "recatalogue"}>
              Re-catalogue <DownOutlined style={{ fontSize: 10 }} />
            </Button>
          </Dropdown>
        </Space>
      </div>

      <div style={{ display: "flex", gap: 28, flexWrap: "wrap", background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: "16px 20px", marginBottom: 18 }}>
        <HeaderStat label="Engine">{run.engine || "deterministic"}</HeaderStat>
        <HeaderStat label="Cards">{run.cards_returned}</HeaderStat>
        <HeaderStat label="Contexts">{run.contexts_sent ?? "—"}</HeaderStat>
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
              return (
                <button
                  key={h.id}
                  onClick={() => { if (!current) runTo(h.id); }}
                  disabled={current}
                  style={{
                    flexShrink: 0, textAlign: "left", cursor: current ? "default" : "pointer",
                    background: current ? "#f5f3ff" : "#fff",
                    border: `1px solid ${current ? "#7c3aed" : "#e8ebf2"}`,
                    borderRadius: 10, padding: "8px 12px", minWidth: 132,
                  }}
                >
                  <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                    <span style={{ fontSize: 13, fontWeight: 700, color: "#1e1b4b" }}>Run #{h.id}</span>
                    {current && <Tag color="purple" style={{ marginInlineEnd: 0, fontSize: 10, lineHeight: "16px" }}>current</Tag>}
                  </div>
                  <div style={{ fontSize: 11, color: "#94a3b8", marginTop: 3 }}>
                    {h.run_at ? new Date(h.run_at).toLocaleString() : "—"}
                  </div>
                  <div style={{ fontSize: 11, color: "#64748b", marginTop: 1 }}>
                    {h.cards_returned} card{h.cards_returned === 1 ? "" : "s"}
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

      {isNoProducts && (
        <Alert
          type="info" showIcon style={{ marginBottom: 18 }}
          message="No Products"
          description={
            <span style={{ fontSize: 12 }}>
              The page fetched fine but had no products or CTAs to catalogue. This is a
              normal outcome, not an error.
            </span>
          }
        />
      )}

      <div style={{ fontSize: 15, fontWeight: 700, color: "#1e1b4b", marginBottom: 10 }}>
        Extracted cards ({cards.length})
      </div>
      {cards.length === 0 ? (
        <Empty description="No cards extracted for this run" />
      ) : (
        <GroupedCards cards={cards} onFlag={(ct, label) => openFlag(ct, label)} />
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
        destroyOnHidden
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

      <Modal
        open={flagOpen}
        onCancel={() => setFlagOpen(false)}
        onOk={submitFlag}
        okText="Add to bucket"
        okButtonProps={{ danger: true, loading: flagSaving, disabled: !flagComment.trim() }}
        destroyOnHidden
        title={
          <Space>
            <FlagOutlined style={{ color: "#dc2626" }} />
            <span>Flag an issue</span>
          </Space>
        }
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 12, marginTop: 8 }}>
          <div>
            <div style={{ fontSize: 12, color: "#64748b", marginBottom: 4 }}>Component</div>
            <Select
              style={{ width: "100%" }}
              value={flagCardType === null ? "__page__" : flagCardType}
              onChange={(v) => {
                if (v === "__page__") { setFlagCardType(null); setFlagLabel("Whole page"); }
                else { setFlagCardType(v); setFlagLabel(v); }
              }}
              options={[
                { value: "__page__", label: "Whole page" },
                ...Object.keys(cardsByType(cards)).map((t) => ({ value: t, label: t })),
              ]}
            />
          </div>
          <div>
            <div style={{ fontSize: 12, color: "#64748b", marginBottom: 4 }}>
              What&apos;s wrong? (this becomes the fix context)
            </div>
            <Input.TextArea
              rows={4}
              value={flagComment}
              onChange={(e) => setFlagComment(e.target.value)}
              placeholder="e.g. CTA text is wrong on the comparison table — picking up the disclaimer link instead of the button."
              autoFocus
            />
          </div>
          <Text type="secondary" style={{ fontSize: 11 }}>
            Captured against run #{run.id} · {urlLabel(run.url)}
          </Text>
        </div>
      </Modal>
    </div>
  );
}

export default function DeterministicRunPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <RunDetailInner />
    </Suspense>
  );
}
