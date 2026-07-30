"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import {
  Alert,
  Button,
  Card,
  ConfigProvider,
  Pagination,
  Space,
  Table,
  Typography,
} from "antd";
import { ExportOutlined, SearchOutlined } from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import Link from "next/link";
import { buildNofollowIssuesExportCsvUrl, fetchNofollowIssuePages } from "../../../../src/lib/api_content";
import type { NofollowIssuePageRow } from "../../../../src/types_content";

const { Text, Paragraph } = Typography;

function fmtDate(v: string | null | undefined): string {
  if (!v) return "—";
  try {
    return new Date(v).toLocaleDateString("en-GB", {
      day: "2-digit",
      month: "short",
      year: "2-digit",
    });
  } catch {
    return v;
  }
}

export default function NofollowIssuesPage() {
  const [rows, setRows] = React.useState<NofollowIssuePageRow[]>([]);
  const [total, setTotal] = React.useState(0);
  const [limit, setLimit] = React.useState(50);
  const [offset, setOffset] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [hasRun, setHasRun] = React.useState(false);
  const [source, setSource] = React.useState<string | null>(null);

  const load = React.useCallback(
    async (next: { limit?: number; offset?: number } = {}) => {
      const l = next.limit ?? limit;
      const o = next.offset ?? offset;
      setLoading(true);
      setError(null);
      setHasRun(true);
      if (next.limit != null) setLimit(next.limit);
      if (next.offset != null) setOffset(next.offset);
      try {
        const data = await fetchNofollowIssuePages(l, o);
        setRows(data.pages);
        setTotal(data.total);
        setSource(data.source || "deterministic");
      } catch (e: unknown) {
        const msg = e instanceof Error ? e.message : "Request failed";
        setError(msg);
        setRows([]);
        setTotal(0);
      } finally {
        setLoading(false);
      }
    },
    [limit, offset],
  );

  const columns: ColumnsType<NofollowIssuePageRow> = [
    {
      title: "URL",
      dataIndex: "url",
      width: 420,
      render: (v: string) => {
        let display = v;
        try {
          const u = new URL(v);
          display = (u.pathname || "/") + (u.search || "");
        } catch {
          /* keep full */
        }
        return (
          <a
            href={v}
            target="_blank"
            rel="noreferrer"
            title={v}
            style={{ whiteSpace: "normal", wordBreak: "break-all", fontSize: 12, lineHeight: 1.35, color: "#1d4ed8" }}
          >
            {display}
          </a>
        );
      },
    },
    {
      title: "Category",
      dataIndex: "primary_category",
      width: 120,
      align: "center",
      render: (v: string | null) => <span style={{ fontSize: 11 }}>{v || "—"}</span>,
    },
    {
      title: "Vertical",
      dataIndex: "vertical",
      width: 100,
      align: "center",
      render: (v: string | null) => <span style={{ fontSize: 11 }}>{v || "—"}</span>,
    },
    {
      title: "Cards w/ issue",
      dataIndex: "affected_listing_count",
      width: 110,
      align: "center",
      render: (_: number, r) => (
        <Text style={{ fontSize: 12 }}>
          {r.affected_card_count ?? r.affected_listing_count}
        </Text>
      ),
    },
    {
      title: "Last catalogued",
      dataIndex: "run_at",
      width: 120,
      align: "center",
      render: (v: string | null | undefined) => (
        <Text style={{ fontSize: 11 }}>{fmtDate(v)}</Text>
      ),
    },
    {
      title: "",
      key: "view",
      width: 88,
      align: "center",
      render: (_: unknown, r: NofollowIssuePageRow) => (
        <Link
          href={`/content/pages/${encodeURIComponent(r.page_id)}?url=${encodeURIComponent(r.url)}`}
          target="_blank"
        >
          <Button size="small" type="primary" ghost>
            View
          </Button>
        </Link>
      ),
    },
  ];

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#1d4ed8", borderRadius: 10 } }}>
      <div className="cx-scope" style={{ maxWidth: 1100, margin: "0 auto", padding: "28px 24px 48px" }}>
        <Card className="cx-card" styles={{ body: { padding: "24px 20px" } }} style={{ marginBottom: 12 }}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: 16, flexWrap: "wrap" }}>
            <div>
              <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, letterSpacing: "-0.02em", color: "#0f172a" }}>
                Nofollow <span className="cx-gradient-text">issues</span>
              </h1>
              <Paragraph type="secondary" style={{ marginBottom: 0, marginTop: 6, maxWidth: 640 }}>
                Pages whose latest deterministic catalogue run has at least one card where an internal link
                uses nofollow, or an external link is missing nofollow — same rules as the catalogue badges.
              </Paragraph>
              <div style={{ marginTop: 10 }}>
                <Link href="/content/utils" style={{ fontSize: 13, color: "#1d4ed8" }}>
                  ← Content tools
                </Link>
              </div>
            </div>
            <Space>
              <Button
                icon={<SearchOutlined />}
                type="primary"
                className="cx-btn-gradient"
                loading={loading}
                onClick={() => load({ offset: 0 })}
              >
                Scan latest runs
              </Button>
              <a href={buildNofollowIssuesExportCsvUrl()} target="_blank" rel="noreferrer">
                <Button icon={<ExportOutlined />}>Export CSV</Button>
              </a>
            </Space>
          </div>
          <div className="cx-accent" style={{ margin: "18px 0 0" }} />
        </Card>

        {hasRun && source ? (
          <Alert
            type="success"
            showIcon
            style={{ marginBottom: 12 }}
            message={`Scanning ${source} beta cards (content_beta_runs) — same store daily tasks write.`}
          />
        ) : null}

        {error ? <Alert type="error" showIcon message={error} style={{ marginBottom: 12 }} /> : null}

        <Card className="cx-card" styles={{ body: { padding: 0 } }}>
          <Table<NofollowIssuePageRow>
            rowKey={(r) => r.page_id || r.url}
            columns={columns}
            dataSource={rows}
            loading={loading}
            pagination={false}
            size="small"
            locale={{ emptyText: hasRun ? "No issues found" : "Click Scan latest runs to fetch" }}
          />
          <div style={{ padding: "12px 16px", display: "flex", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              {hasRun && !loading ? (total === 0 ? "No pages matched." : `${total} page(s) with issues.`) : null}
            </Text>
            <Pagination
              current={Math.floor(offset / limit) + 1}
              pageSize={limit}
              total={total}
              onChange={(p, ps) => load({ offset: (p - 1) * ps, limit: ps })}
              showSizeChanger
              pageSizeOptions={[25, 50, 100] as unknown as string[]}
              showTotal={(t) => `${t} pages`}
              size="small"
              disabled={!hasRun}
            />
          </div>
        </Card>
      </div>
    </ConfigProvider>
  );
}
