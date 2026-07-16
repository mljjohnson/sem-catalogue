"use client";

import React from "react";
import axios from "axios";
import { Progress, Button, Space, App, Popconfirm } from "antd";
import { ClearOutlined } from "@ant-design/icons";
import { getCBase } from "../workspace/shared";

type ActiveProgress = {
  active: boolean;
  total?: number;
  done?: number;
  complete?: number;
  no_data?: number;
  running?: number;
  pending?: number;
  failed?: number;
};

// Persistent cataloguing progress bar for the deterministic workspace. Polls the
// active-progress endpoint every few seconds and shows a bar + breakdown only
// while a batch is in flight; auto-hides when the queue drains. Lives in the
// layout so it follows the user across every page of the workspace.
export default function DeterministicProgressBanner() {
  const { message } = App.useApp();
  const [prog, setProg] = React.useState<ActiveProgress | null>(null);
  const [clearing, setClearing] = React.useState(false);

  // Server-Sent Events: the backend pushes a snapshot on every change (plus a
  // heartbeat). EventSource reconnects on its own if the stream drops, so there's
  // no client-side polling loop to manage. One-shot fallback fetch on error.
  React.useEffect(() => {
    const url = `${getCBase()}/active-progress/stream?engine=deterministic`;
    const es = new EventSource(url, { withCredentials: true });
    es.onmessage = (ev) => {
      try { setProg(JSON.parse(ev.data)); } catch { /* ignore malformed frame */ }
    };
    es.onerror = () => {
      // EventSource will auto-retry; nothing to do but keep the last state.
    };
    return () => es.close();
  }, []);

  const refresh = React.useCallback(async () => {
    try {
      const r = await axios.get(`${getCBase()}/active-progress`, {
        params: { engine: "deterministic" },
      });
      setProg(r.data);
    } catch {
      /* non-fatal */
    }
  }, []);

  const clearStuck = async () => {
    setClearing(true);
    try {
      const r = await axios.post(`${getCBase()}/runs/reap-stale`, {
        older_than_minutes: 0, engine: "deterministic",
      });
      const n = r.data?.reaped ?? 0;
      message.success(n ? `Cleared ${n} stuck run(s)` : "Nothing stuck to clear");
      refresh();
    } catch {
      message.error("Failed to clear stuck runs");
    } finally {
      setClearing(false);
    }
  };

  if (!prog?.active) return null;

  const total = prog.total || 0;
  const done = prog.done || 0;
  const pct = total ? Math.round((done / total) * 100) : 0;
  const running = prog.running || 0;
  const pending = prog.pending || 0;
  const failed = prog.failed || 0;
  const complete = prog.complete || 0;
  const noData = prog.no_data || 0;

  const Chip = ({ label, value, color }: { label: string; value: number; color: string }) => (
    <span style={{ fontSize: 12, color: "#475569" }}>
      <span style={{ display: "inline-block", width: 8, height: 8, borderRadius: 2, background: color, marginRight: 5 }} />
      {value} {label}
    </span>
  );

  return (
    <div style={{ background: "#f5f3ff", borderBottom: "1px solid #ddd6fe" }}>
      <div style={{ maxWidth: 1280, margin: "0 auto", padding: "10px 24px", display: "flex", alignItems: "center", gap: 18, flexWrap: "wrap" }}>
        <div style={{ display: "flex", alignItems: "center", gap: 10, minWidth: 280, flex: "1 1 320px" }}>
          <span style={{ fontSize: 13, fontWeight: 700, color: "#5b21b6", whiteSpace: "nowrap" }}>
            Cataloguing {done}/{total}
          </span>
          <Progress
            percent={pct}
            size="small"
            strokeColor="#7c3aed"
            status={pending + running > 0 ? "active" : "normal"}
            style={{ flex: 1, marginBottom: 0 }}
          />
        </div>
        <Space size={14} wrap>
          <Chip label="catalogued" value={complete} color="#16a34a" />
          {noData > 0 && <Chip label="no products" value={noData} color="#caa53a" />}
          <Chip label="running" value={running} color="#7c3aed" />
          <Chip label="queued" value={pending} color="#94a3b8" />
          {failed > 0 && <Chip label="failed" value={failed} color="#dc2626" />}
        </Space>
        <Popconfirm
          title="Clear stuck runs?"
          description="Marks any still-pending/running deterministic run as failed. Use after a server restart."
          okText="Clear"
          onConfirm={clearStuck}
        >
          <Button size="small" icon={<ClearOutlined />} loading={clearing}>
            Clear stuck
          </Button>
        </Popconfirm>
      </div>
    </div>
  );
}
