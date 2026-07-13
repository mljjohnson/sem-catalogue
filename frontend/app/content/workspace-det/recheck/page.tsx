"use client";

import React from "react";
import Link from "next/link";
import axios from "axios";
import { Button, Spin, Empty, App, Typography, Tag, Alert, Collapse, Statistic } from "antd";
import { SafetyOutlined, ExportOutlined } from "@ant-design/icons";
import { getCBase, urlLabel } from "../../workspace/shared";

const { Text } = Typography;

type FieldIssue = {
  identity: string;
  card_type: string | null;
  product_name: string | null;
  brand_name: string | null;
  field_score?: number;
  mismatches?: { field: string; expected: unknown; actual: unknown }[];
};
type CardDesc = {
  identity: string;
  card_type: string | null;
  product_name: string | null;
  brand_name: string | null;
};
type Result = {
  run_id: number;
  url: string;
  vertical: string | null;
  page_type: string | null;
  changed?: boolean;
  score?: number;
  n_baseline?: number;
  n_fresh?: number;
  missing?: CardDesc[];
  extra?: CardDesc[];
  field_issues?: FieldIssue[];
  error?: string;
};
type RecheckResponse = {
  engine: string;
  checked: number;
  changed: number;
  unchanged: number;
  errors: number;
  results: Result[];
};

// Re-check approved pages: the spot-check safety net for deterministic heuristic
// edits. Re-runs every approved page and shows only the cards that moved vs the
// approved snapshot — so a fix for one layout/section that quietly broke another
// surfaces here. Uses the Approve data; it's a button, not a standing system.
function RecheckInner() {
  const { message } = App.useApp();
  const [running, setRunning] = React.useState(false);
  const [resp, setResp] = React.useState<RecheckResponse | null>(null);

  const runPath = (r: Result) => {
    const p = new URLSearchParams({
      id: String(r.run_id), v: r.vertical || "", pt: r.page_type || "", region: "us",
    });
    return `/content/workspace-det/run?${p.toString()}`;
  };

  const run = async () => {
    setRunning(true);
    try {
      const r = await axios.post(`${getCBase()}/recheck-approved`, { engine: "deterministic" });
      setResp(r.data);
      const n = r.data?.changed ?? 0;
      if (n === 0) message.success("All approved pages still match — nothing changed");
      else message.warning(`${n} approved page(s) changed since approval`);
    } catch {
      message.error("Re-check failed");
    } finally {
      setRunning(false);
    }
  };

  const renderResult = (r: Result) => {
    if (r.error) {
      return (
        <Alert
          key={r.run_id} type="error" showIcon style={{ marginBottom: 10 }}
          message={<span>{urlLabel(r.url)} — could not re-check</span>}
          description={<Text type="secondary" style={{ fontSize: 12 }}>{r.error}</Text>}
        />
      );
    }
    const items = [{
      key: String(r.run_id),
      label: (
        <div style={{ display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
          <Text strong style={{ fontSize: 13 }}>{urlLabel(r.url)}</Text>
          {r.vertical && <Tag color="purple" style={{ marginInlineEnd: 0 }}>{r.vertical}</Tag>}
          {r.page_type && <Tag style={{ marginInlineEnd: 0 }}>{r.page_type}</Tag>}
          <Tag color="orange" style={{ marginInlineEnd: 0 }}>score {r.score}</Tag>
          <Text type="secondary" style={{ fontSize: 12 }}>
            {r.n_baseline} → {r.n_fresh} cards
          </Text>
          <Link href={runPath(r)} style={{ fontSize: 12, color: "#7c3aed" }}>
            Open run <ExportOutlined style={{ fontSize: 10 }} />
          </Link>
        </div>
      ),
      children: (
        <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
          {(r.missing?.length ?? 0) > 0 && (
            <div>
              <Text strong style={{ fontSize: 12, color: "#dc2626" }}>Cards now MISSING ({r.missing!.length})</Text>
              <ul style={{ margin: "4px 0 0", paddingInlineStart: 18 }}>
                {r.missing!.map((c, i) => (
                  <li key={i} style={{ fontSize: 12 }}>
                    <Tag style={{ marginInlineEnd: 4 }}>{c.card_type}</Tag>
                    {c.brand_name} · {c.product_name}
                  </li>
                ))}
              </ul>
            </div>
          )}
          {(r.extra?.length ?? 0) > 0 && (
            <div>
              <Text strong style={{ fontSize: 12, color: "#d97706" }}>NEW extra cards ({r.extra!.length})</Text>
              <ul style={{ margin: "4px 0 0", paddingInlineStart: 18 }}>
                {r.extra!.map((c, i) => (
                  <li key={i} style={{ fontSize: 12 }}>
                    <Tag style={{ marginInlineEnd: 4 }}>{c.card_type}</Tag>
                    {c.brand_name} · {c.product_name}
                  </li>
                ))}
              </ul>
            </div>
          )}
          {(r.field_issues?.length ?? 0) > 0 && (
            <div>
              <Text strong style={{ fontSize: 12, color: "#0891b2" }}>Field changes ({r.field_issues!.length})</Text>
              {r.field_issues!.map((fi, i) => (
                <div key={i} style={{ marginTop: 4, fontSize: 12 }}>
                  <Text type="secondary">{fi.brand_name} · {fi.product_name}:</Text>
                  <ul style={{ margin: "2px 0 0", paddingInlineStart: 18 }}>
                    {(fi.mismatches || []).map((m, j) => (
                      <li key={j}>
                        <code>{m.field}</code>: <Text delete type="secondary">{String(m.expected)}</Text>
                        {" → "}<Text>{String(m.actual)}</Text>
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
            </div>
          )}
        </div>
      ),
    }];
    return <Collapse key={r.run_id} items={items} style={{ marginBottom: 10 }} />;
  };

  return (
    <div>
      <Link href="/content/workspace-det" style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>
        ← Back to workspace
      </Link>

      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", flexWrap: "wrap", gap: 16, margin: "10px 0 18px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>
            <SafetyOutlined style={{ color: "#0f766e", marginRight: 8 }} />
            Re-check approved pages
          </h1>
          <Text type="secondary" style={{ fontSize: 13 }}>
            Re-runs every approved page through the deterministic engine and shows only what
            changed since you approved it. Run this after editing the extractor to confirm a
            fix didn&apos;t move cards on pages you&apos;d already signed off.
          </Text>
        </div>
        <Button type="primary" icon={<SafetyOutlined />} loading={running} onClick={run}
          style={{ background: "#0f766e", borderColor: "#0f766e" }}>
          Re-check now
        </Button>
      </div>

      {running && (
        <div style={{ textAlign: "center", padding: 60 }}>
          <Spin /> <div style={{ marginTop: 12, fontSize: 13, color: "#64748b" }}>Re-running approved pages…</div>
        </div>
      )}

      {!running && resp && (
        <>
          <div style={{ display: "flex", gap: 28, flexWrap: "wrap", background: "#fff", border: "1px solid #e8ebf2", borderRadius: 12, padding: "16px 20px", marginBottom: 18 }}>
            <Statistic title="Checked" value={resp.checked} />
            <Statistic title="Changed" value={resp.changed} valueStyle={{ color: resp.changed ? "#d97706" : "#16a34a" }} />
            <Statistic title="Unchanged" value={resp.unchanged} valueStyle={{ color: "#16a34a" }} />
            <Statistic title="Errors" value={resp.errors} valueStyle={{ color: resp.errors ? "#dc2626" : undefined }} />
          </div>

          {resp.results.length === 0 ? (
            <Alert type="success" showIcon message="No changes — every approved page still matches its approved snapshot." />
          ) : (
            resp.results.map(renderResult)
          )}
        </>
      )}

      {!running && !resp && (
        <Empty description="Run a re-check to compare approved pages against the current extractor" style={{ marginTop: 60 }} />
      )}
    </div>
  );
}

export default function RecheckPage() {
  return <RecheckInner />;
}
