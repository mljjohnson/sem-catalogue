"use client";

import React from "react";
import Link from "next/link";
import axios from "axios";
import {
  Segmented, Spin, Empty, Tag, Button, Space, Typography, App, Popconfirm, Tooltip,
} from "antd";
import {
  FlagOutlined, CopyOutlined, CheckCircleOutlined, DeleteOutlined,
  ReloadOutlined, ExportOutlined, RedoOutlined,
} from "@ant-design/icons";
import { getWBase, urlLabel } from "../../workspace/shared";

const { Text } = Typography;

// The "issue bucket" — every component/page the user flagged while reviewing,
// grouped by page so the context reads page-by-page. From here they can copy a
// markdown context bundle (paste straight into a fix conversation), resolve a
// flag once handled, or clear it.
type Issue = {
  id: number;
  run_id: number | null;
  url: string;
  vertical: string | null;
  page_type: string | null;
  region: string | null;
  engine: string;
  card_type: string | null;
  card_index: number | null;
  component_label: string | null;
  comment: string;
  status: string;
  created_at: string | null;
  created_by: string | null;
};
type Group = {
  url: string;
  vertical: string | null;
  page_type: string | null;
  region: string | null;
  run_id: number | null;
  issues: Issue[];
};
type IssuesResponse = {
  total: number;
  open: number;
  issues: Issue[];
  groups: Group[];
};

type StatusFilter = "open" | "resolved" | "all";

function runHref(g: Group): string {
  const params = new URLSearchParams({
    id: String(g.run_id ?? ""),
    v: g.vertical || "",
    pt: g.page_type || "",
    region: g.region || "us",
  });
  return `/content/workspace-det/run?${params.toString()}`;
}

// Build a markdown context bundle for a single page (or the whole bucket) so the
// user can paste it straight into a fix conversation.
function groupMarkdown(g: Group): string {
  const lines: string[] = [];
  lines.push(`## ${g.vertical || "?"} · ${g.page_type || "?"}${g.region ? ` · ${g.region.toUpperCase()}` : ""}`);
  lines.push(`URL: ${g.url}`);
  if (g.run_id) lines.push(`Run: #${g.run_id}`);
  lines.push("");
  for (const it of g.issues) {
    const comp = it.component_label || it.card_type || "Whole page";
    lines.push(`- **${comp}** — ${it.comment}`);
  }
  return lines.join("\n");
}

function allMarkdown(groups: Group[]): string {
  return [
    "# Issue bucket — deterministic extractor",
    "",
    ...groups.map((g) => groupMarkdown(g)),
  ].join("\n\n");
}

export default function IssueBucketPage() {
  const { message } = App.useApp();
  const [status, setStatus] = React.useState<StatusFilter>("open");
  const [data, setData] = React.useState<IssuesResponse | null>(null);
  const [loading, setLoading] = React.useState(false);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getWBase()}/issues`, { params: { status, engine: "deterministic" } });
      setData(r.data);
    } catch {
      setData(null);
    } finally {
      setLoading(false);
    }
  }, [status]);

  React.useEffect(() => { load(); }, [load]);

  const copy = async (text: string, what: string) => {
    try {
      await navigator.clipboard.writeText(text);
      message.success(`Copied ${what}`);
    } catch {
      message.error("Clipboard unavailable");
    }
  };

  const resolve = async (id: number, next: string) => {
    try {
      await axios.patch(`${getWBase()}/issues/${id}`, { status: next });
      load();
    } catch {
      message.error("Update failed");
    }
  };

  const remove = async (id: number) => {
    try {
      await axios.delete(`${getWBase()}/issues/${id}`);
      load();
    } catch {
      message.error("Delete failed");
    }
  };

  const groups = data?.groups || [];

  return (
    <div>
      <Link href="/content/workspace-det" style={{ fontSize: 12, color: "#7c3aed", textDecoration: "none" }}>
        ← All sections
      </Link>

      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between", gap: 16, flexWrap: "wrap", margin: "10px 0 16px" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>
            <FlagOutlined style={{ color: "#dc2626", marginRight: 8 }} />
            Issue bucket
          </h1>
          <p style={{ margin: "4px 0 0", color: "#64748b", fontSize: 13 }}>
            Components you flagged while reviewing. Copy the context for a page, hand it off to fix, then resolve.
          </p>
        </div>
        <Space>
          <Button icon={<ReloadOutlined />} onClick={load}>Refresh</Button>
          {groups.length > 0 && (
            <Button
              type="primary"
              icon={<CopyOutlined />}
              onClick={() => copy(allMarkdown(groups), "all issue context")}
            >
              Copy all context
            </Button>
          )}
        </Space>
      </div>

      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 20, flexWrap: "wrap" }}>
        <Segmented
          value={status}
          onChange={(v) => setStatus(v as StatusFilter)}
          options={[
            { label: "Open", value: "open" },
            { label: "Resolved", value: "resolved" },
            { label: "All", value: "all" },
          ]}
        />
        {data && (
          <Text type="secondary" style={{ fontSize: 12 }}>
            {data.total} issue{data.total === 1 ? "" : "s"} · {data.open} open
          </Text>
        )}
      </div>

      {loading && !data ? (
        <div style={{ textAlign: "center", padding: 80 }}><Spin /></div>
      ) : groups.length === 0 ? (
        <Empty description="No flagged issues" style={{ padding: 60 }} />
      ) : (
        <div style={{ display: "flex", flexDirection: "column", gap: 16, opacity: loading ? 0.6 : 1 }}>
          {groups.map((g) => (
            <div key={g.url} style={{ background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14, padding: 18 }}>
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 12, flexWrap: "wrap" }}>
                <div style={{ minWidth: 0 }}>
                  <Space size={8} wrap>
                    {g.vertical && <Tag color="purple">{g.vertical}</Tag>}
                    {g.page_type && <Tag>{g.page_type}</Tag>}
                    {g.region && <Tag color="blue">{g.region.toUpperCase()}</Tag>}
                  </Space>
                  <div style={{ marginTop: 6 }}>
                    <a href={g.url} target="_blank" rel="noreferrer" style={{ fontSize: 13, color: "#7c3aed" }}>
                      {urlLabel(g.url)} <ExportOutlined style={{ fontSize: 11 }} />
                    </a>
                  </div>
                </div>
                <Space>
                  {g.run_id && (
                    <Link href={runHref(g)}>
                      <Button size="small" icon={<RedoOutlined />}>Open run #{g.run_id}</Button>
                    </Link>
                  )}
                  <Tooltip title="Copy this page's issues as markdown context">
                    <Button size="small" icon={<CopyOutlined />} onClick={() => copy(groupMarkdown(g), "page context")}>
                      Copy context
                    </Button>
                  </Tooltip>
                </Space>
              </div>

              <div style={{ marginTop: 12, display: "flex", flexDirection: "column", gap: 8 }}>
                {g.issues.map((it) => {
                  const resolved = it.status === "resolved";
                  return (
                    <div
                      key={it.id}
                      style={{
                        display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 12,
                        padding: "10px 12px", borderRadius: 10,
                        background: resolved ? "#f8fafc" : "#fef2f2",
                        border: `1px solid ${resolved ? "#e2e8f0" : "#fecaca"}`,
                        opacity: resolved ? 0.7 : 1,
                      }}
                    >
                      <div style={{ minWidth: 0 }}>
                        <Tag color={resolved ? "default" : "red"} style={{ marginInlineEnd: 8 }}>
                          {it.component_label || it.card_type || "Whole page"}
                        </Tag>
                        <span style={{ fontSize: 13, color: "#334155", textDecoration: resolved ? "line-through" : "none" }}>
                          {it.comment}
                        </span>
                        <div style={{ fontSize: 11, color: "#94a3b8", marginTop: 3 }}>
                          {it.created_at ? new Date(it.created_at).toLocaleString() : ""}
                        </div>
                      </div>
                      <Space size={4}>
                        {resolved ? (
                          <Tooltip title="Reopen">
                            <Button size="small" type="text" icon={<FlagOutlined />} onClick={() => resolve(it.id, "open")} />
                          </Tooltip>
                        ) : (
                          <Tooltip title="Mark resolved">
                            <Button size="small" type="text" icon={<CheckCircleOutlined style={{ color: "#16a34a" }} />} onClick={() => resolve(it.id, "resolved")} />
                          </Tooltip>
                        )}
                        <Popconfirm title="Delete this issue?" onConfirm={() => remove(it.id)} okText="Delete" okButtonProps={{ danger: true }}>
                          <Button size="small" type="text" icon={<DeleteOutlined style={{ color: "#94a3b8" }} />} />
                        </Popconfirm>
                      </Space>
                    </div>
                  );
                })}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
