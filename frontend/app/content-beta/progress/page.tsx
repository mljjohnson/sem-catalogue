"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import {
  Card, Typography, Progress, Tag, Table, Space, Button, ConfigProvider, Alert,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  CheckCircleFilled, CloseCircleFilled, LoadingOutlined, ClockCircleOutlined,
  SwapOutlined, StopOutlined, ReloadOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type RunStatus =
  | "pending" | "running"
  | "complete" | "no_data"
  | "failed" | "unreachable" | "redirected"
  | "cancelled" | "unknown";

type RunRow = {
  id: number;
  url: string;
  status: RunStatus;
  cards_returned: number;
  error: string | null;
  http_status: number | null;
  redirect_location: string | null;
  finished_at: string | null;
  run_at: string | null;
};

const TERMINAL: ReadonlySet<RunStatus> = new Set([
  "complete", "no_data", "failed", "unreachable", "redirected", "cancelled",
]);

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
}

function StatusBadge({ row }: { row: RunRow }) {
  switch (row.status) {
    case "pending":
      return <Tag icon={<ClockCircleOutlined />}>Pending</Tag>;
    case "running":
      return <Tag color="processing" icon={<LoadingOutlined />}>Running</Tag>;
    case "complete":
      return <Tag color="green" icon={<CheckCircleFilled />}>Done · {row.cards_returned} cards</Tag>;
    case "no_data":
      return <Tag color="gold">No products</Tag>;
    case "redirected":
      return <Tag color="purple" icon={<SwapOutlined />}>Redirected</Tag>;
    case "unreachable":
      return <Tag color="orange">Unreachable {row.http_status ? `(${row.http_status})` : ""}</Tag>;
    case "failed":
      return <Tag color="red" icon={<CloseCircleFilled />}>Failed</Tag>;
    case "cancelled":
      return <Tag icon={<StopOutlined />}>Cancelled</Tag>;
    default:
      return <Tag>{row.status}</Tag>;
  }
}

// Next 15 + Turbopack requires useSearchParams() to be inside a Suspense
// boundary even in client components, so static prerendering can complete the
// initial HTML up to the boundary. We split the page into an inner component
// that uses useSearchParams and a default export that wraps it in <Suspense>.
function ProgressPageInner() {
  const sp = useSearchParams();
  const idsParam = sp.get("ids") || "";
  const ids = React.useMemo(
    () => idsParam.split(",").map((s) => s.trim()).filter(Boolean),
    [idsParam],
  );

  const [rows, setRows] = React.useState<RunRow[]>([]);
  const [loading, setLoading] = React.useState(true);
  const [connError, setConnError] = React.useState<string | null>(null);
  const consecutiveErrors = React.useRef(0);
  const stoppedRef = React.useRef(false);

  const poll = React.useCallback(async () => {
    if (stoppedRef.current || !ids.length) return;
    try {
      const res = await axios.get(`${API_BASE}/content-beta-api/runs/by-ids`, {
        params: { ids: ids.join(",") },
        // Backend is under load while extractions are running — give it room.
        timeout: 30_000,
      });
      consecutiveErrors.current = 0;
      setConnError(null);
      setRows(res.data.runs || []);
      setLoading(false);
      const allDone = (res.data.runs as RunRow[] | undefined)?.every((r) => TERMINAL.has(r.status));
      if (allDone) {
        stoppedRef.current = true;
      }
    } catch (e: unknown) {
      consecutiveErrors.current += 1;
      setLoading(false);
      if (consecutiveErrors.current >= 5) {
        setConnError("Lost connection to backend. Polling paused — click Retry once it's back.");
        stoppedRef.current = true;
      } else {
        const msg = e instanceof Error ? e.message : String(e);
        setConnError(`Backend unreachable (${msg.slice(0, 80)}) — retrying…`);
      }
    }
  }, [ids]);

  React.useEffect(() => {
    stoppedRef.current = false;
    consecutiveErrors.current = 0;
    if (!ids.length) {
      setLoading(false);
      return;
    }
    poll();
    const t = setInterval(() => {
      if (stoppedRef.current) {
        clearInterval(t);
        return;
      }
      poll();
    }, 5000);
    return () => clearInterval(t);
  }, [ids, poll]);

  const retry = () => {
    stoppedRef.current = false;
    consecutiveErrors.current = 0;
    setConnError(null);
    poll();
  };

  // ─── derived counters ─────────────────────────────────────────────────────
  const counts = React.useMemo(() => {
    const c = {
      total: ids.length,
      pending: 0, running: 0, complete: 0, failed: 0,
      no_data: 0, redirected: 0, unreachable: 0, cancelled: 0,
    };
    for (const r of rows) {
      if (r.status in c) (c as Record<string, number>)[r.status] += 1;
    }
    const done = c.complete + c.no_data + c.redirected + c.unreachable + c.failed + c.cancelled;
    const pct = c.total ? Math.round((done / c.total) * 100) : 0;
    return { ...c, done, pct };
  }, [rows, ids.length]);

  const allDone = counts.done === counts.total && counts.total > 0;

  const columns: ColumnsType<RunRow> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string) => (
        <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>
          {urlLabel(u)}
        </a>
      ),
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      width: 220,
      render: (_: string, r) => <StatusBadge row={r} />,
    },
    {
      title: "",
      key: "open",
      width: 80,
      render: (_: unknown, r) =>
        TERMINAL.has(r.status) ? (
          <Link href={`/content-beta/runs?run=${r.id}`} style={{ fontSize: 11 }}>
            Run #{r.id} ↗
          </Link>
        ) : null,
    },
  ];

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="todo" />

        <div style={{ marginBottom: 12 }}>
          <Title level={3} style={{ margin: 0 }}>Batch progress</Title>
          <Text type="secondary">
            Live status of the URLs you just submitted. This page polls every 3 seconds and stops automatically when everything finishes.
          </Text>
          <div className="title-accent" style={{ marginTop: 8 }} />
        </div>

        {connError && (
          <Alert
            type="warning"
            showIcon
            message={connError}
            style={{ marginBottom: 12 }}
            action={
              <Button size="small" icon={<ReloadOutlined />} onClick={retry}>
                Retry
              </Button>
            }
          />
        )}

        {!ids.length && (
          <Alert
            type="info"
            showIcon
            message="No run IDs supplied. Open this page via the Catalogue button on the To Do view."
            style={{ marginBottom: 12 }}
          />
        )}

        <Card size="small" className="elevate fade-in" style={{ marginBottom: 12 }}>
          <Space direction="vertical" style={{ width: "100%" }} size={8}>
            <Space style={{ width: "100%", justifyContent: "space-between" }}>
              <Space size={12} wrap>
                <Text strong style={{ fontSize: 13 }}>
                  {counts.done} / {counts.total} done
                </Text>
                {counts.pending > 0 && <Tag>{counts.pending} pending</Tag>}
                {counts.running > 0 && <Tag color="processing">{counts.running} running</Tag>}
                {counts.complete > 0 && <Tag color="green">{counts.complete} complete</Tag>}
                {counts.no_data > 0 && <Tag color="gold">{counts.no_data} no products</Tag>}
                {counts.redirected > 0 && <Tag color="purple">{counts.redirected} redirected</Tag>}
                {counts.unreachable > 0 && <Tag color="orange">{counts.unreachable} unreachable</Tag>}
                {counts.failed > 0 && <Tag color="red">{counts.failed} failed</Tag>}
                {counts.cancelled > 0 && <Tag>{counts.cancelled} cancelled</Tag>}
              </Space>
              {allDone && (
                <Link href="/content-beta/todo">
                  <Button size="small">Back to To Do</Button>
                </Link>
              )}
            </Space>
            <Progress
              percent={counts.pct}
              status={allDone ? "success" : "active"}
              showInfo
              strokeColor={allDone ? "#16a34a" : { from: "#6366f1", to: "#8b5cf6" }}
            />
          </Space>
        </Card>

        <Card size="small" className="elevate fade-in" styles={{ body: { padding: 0 } }}>
          {loading && <div className="loading-bar" />}
          <Table<RunRow>
            dataSource={rows}
            columns={columns}
            rowKey={(r) => String(r.id)}
            pagination={false}
            size="small"
            loading={loading && rows.length === 0}
          />
        </Card>
      </div>
    </ConfigProvider>
  );
}

export default function ProgressPage() {
  return (
    <React.Suspense fallback={null}>
      <ProgressPageInner />
    </React.Suspense>
  );
}
