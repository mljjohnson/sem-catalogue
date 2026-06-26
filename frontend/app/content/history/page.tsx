"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card, Typography, Input, Button, Space, Table, Tag, message, Drawer, Divider,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  CheckCircleFilled, CloseCircleFilled, BulbOutlined,
  LinkOutlined, ExperimentOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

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
  validated_at?: string;
  error?: string;
} | null;

type HistoryRow = {
  run_id: number;
  url: string;
  run_at: string;
  cards_returned: number;
  verdict: Verdict;
  missing: number;
  extra: number;
  field_issues: number;
  validation_full: FullValidation;
};

async function fetchJSON(url: string) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return r.json();
}

function runToHistoryRow(run: any): HistoryRow {
  const v = run.validation || {};
  let verdict: Verdict = null;
  if (v.verdict === "pass") verdict = "pass";
  else if (v.verdict === "issues_found") verdict = "issues_found";
  else if (v.verdict === "fail") verdict = "fail";
  return {
    run_id: run.id,
    url: run.url,
    run_at: run.run_at,
    cards_returned: run.cards_returned ?? 0,
    verdict,
    missing: v.missing_widgets?.length || 0,
    extra: v.extra_cards?.length || 0,
    field_issues: v.field_issues?.length || 0,
    validation_full: v,
  };
}

function formatTs(iso?: string) {
  if (!iso) return "";
  try {
    const utc = iso.endsWith("Z") || iso.includes("+") ? iso : iso + "Z";
    return new Date(utc).toLocaleString("en-GB", {
      day: "2-digit", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit",
    });
  } catch { return iso; }
}

export default function ValidationHistoryPage() {
  const [items, setItems] = React.useState<HistoryRow[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [verdictFilter, setVerdictFilter] = React.useState<"all" | Verdict>("all");
  const [search, setSearch] = React.useState("");
  const [drawerRow, setDrawerRow] = React.useState<HistoryRow | null>(null);

  const fetchData = React.useCallback(async () => {
    setLoading(true);
    try {
      const data = await fetchJSON(`${API_BASE}/content-api/runs/validated?limit=500`);
      setItems((data || []).map(runToHistoryRow));
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Failed to load history: ${msg}`);
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { fetchData(); }, [fetchData]);

  const filtered = React.useMemo(() => {
    let result = items;
    if (verdictFilter !== "all") result = result.filter((r) => r.verdict === verdictFilter);
    if (search) {
      const q = search.toLowerCase();
      result = result.filter((r) => r.url.toLowerCase().includes(q));
    }
    return result;
  }, [items, verdictFilter, search]);

  const counts = React.useMemo(() => ({
    all: items.length,
    pass: items.filter((r) => r.verdict === "pass").length,
    issues_found: items.filter((r) => r.verdict === "issues_found").length,
    fail: items.filter((r) => r.verdict === "fail").length,
  }), [items]);

  const columns: ColumnsType<HistoryRow> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space size={4} direction="vertical" style={{ width: "100%" }}>
          <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>
            <LinkOutlined style={{ marginRight: 4 }} />
            {u.length > 90 ? u.slice(0, 90) + "…" : u}
          </a>
          <Text type="secondary" style={{ fontSize: 10 }}>
            Run #{r.run_id} · {r.cards_returned} cards · {formatTs(r.run_at)}
          </Text>
        </Space>
      ),
    },
    {
      title: "Verdict",
      key: "verdict",
      width: 220,
      render: (_: any, r) => {
        if (r.verdict === "pass") return <Tag color="green" style={{ fontSize: 10 }}><CheckCircleFilled /> Pass</Tag>;
        if (r.verdict === "issues_found") {
          const total = (r.missing ?? 0) + (r.extra ?? 0) + (r.field_issues ?? 0);
          return (
            <Space size={4}>
              <Tag color="orange" style={{ fontSize: 10 }}><BulbOutlined /> {total} issues</Tag>
              <Text type="secondary" style={{ fontSize: 10 }}>
                {r.missing ? `${r.missing} missing` : ""}{r.missing && r.extra ? " · " : ""}
                {r.extra ? `${r.extra} extra` : ""}{(r.missing || r.extra) && r.field_issues ? " · " : ""}
                {r.field_issues ? `${r.field_issues} field` : ""}
              </Text>
            </Space>
          );
        }
        if (r.verdict === "fail") return <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Fail</Tag>;
        return null;
      },
    },
    {
      title: "",
      key: "open",
      width: 120,
      render: (_: any, r) => (
        <Space size={4}>
          <a href={`/catalogue/content/runs?run=${r.run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11 }}>
            <ExperimentOutlined /> Run ↗
          </a>
        </Space>
      ),
    },
  ];

  return (
    <div style={{ maxWidth: 1280, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="history" />

      <Title level={3} style={{ margin: 0 }}>Validation history</Title>
      <Text type="secondary">Every run that has been validated against a screenshot.</Text>
      <div className="title-accent" style={{ marginTop: 8, marginBottom: 24 }} />

      <Card size="small" style={{ marginBottom: 12 }} styles={{ body: { padding: "10px 14px" } }}>
        <Space wrap size={8}>
          <Input.Search
            placeholder="Filter by URL"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            allowClear
            style={{ width: 320 }}
            size="small"
          />
          <Space size={4}>
            <Button size="small" type={verdictFilter === "all" ? "primary" : "default"} onClick={() => setVerdictFilter("all")}>All ({counts.all})</Button>
            <Button size="small" type={verdictFilter === "pass" ? "primary" : "default"} onClick={() => setVerdictFilter("pass")}>Pass ({counts.pass})</Button>
            <Button size="small" type={verdictFilter === "issues_found" ? "primary" : "default"} onClick={() => setVerdictFilter("issues_found")}>Issues ({counts.issues_found})</Button>
            <Button size="small" type={verdictFilter === "fail" ? "primary" : "default"} onClick={() => setVerdictFilter("fail")}>Fail ({counts.fail})</Button>
          </Space>
          <Button size="small" onClick={fetchData} loading={loading}>Refresh</Button>
        </Space>
      </Card>

      <Card size="small" styles={{ body: { padding: 0 } }}>
        <Table<HistoryRow>
          dataSource={filtered}
          rowKey={(r) => `hist-${r.run_id}`}
          pagination={{ pageSize: 25, showSizeChanger: true, size: "small" }}
          size="small"
          loading={loading}
          onRow={(record) => ({
            onClick: () => setDrawerRow(record),
            style: { cursor: "pointer" },
          })}
          columns={columns}
        />
      </Card>

      <HistoryDrawer row={drawerRow} onClose={() => setDrawerRow(null)} />
    </div>
  );
}

function HistoryDrawer({ row, onClose }: { row: HistoryRow | null; onClose: () => void }) {
  if (!row) return null;
  const v = row.validation_full;

  return (
    <Drawer
      open={!!row}
      onClose={onClose}
      title={
        <Space size={8}>
          <Text strong style={{ fontSize: 14 }}>Run #{row.run_id}</Text>
          <a href={`/catalogue/content/runs?run=${row.run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11 }}>
            <ExperimentOutlined /> Open full run ↗
          </a>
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
          <div style={{ marginTop: 4 }}>
            <Text type="secondary" style={{ fontSize: 11 }}>
              {row.cards_returned} cards · {formatTs(row.run_at)}
            </Text>
          </div>
        </Card>

        <Card size="small" title="Validation" styles={{ body: { padding: "10px 14px" } }}>
          <Space direction="vertical" size={8} style={{ width: "100%" }}>
            <div>
              {v?.verdict === "pass" ? <Tag color="green"><CheckCircleFilled /> Pass</Tag>
               : v?.verdict === "issues_found" ? <Tag color="orange"><BulbOutlined /> Issues found</Tag>
               : v?.verdict === "fail" ? <Tag color="red"><CloseCircleFilled /> Fail</Tag>
               : <Tag>Unknown</Tag>}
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

            {(v?.missing_widgets?.length || 0) > 0 && (
              <div>
                <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Missing widgets ({v?.missing_widgets?.length})</Divider>
                <Space direction="vertical" size={4} style={{ width: "100%" }}>
                  {v?.missing_widgets?.map((m, idx) => (
                    <div key={`m-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                      <Tag style={{ fontSize: 10 }}>{m.type}</Tag>
                      <Text style={{ fontSize: 12 }}>{m.description}</Text>
                      {m.approximate_location && <div><Text type="secondary" style={{ fontSize: 11 }}>{m.approximate_location}</Text></div>}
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
      </Space>
    </Drawer>
  );
}
