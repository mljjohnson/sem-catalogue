"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import {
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

export default function NofollowIssuesPage() {
  const [rows, setRows] = React.useState<NofollowIssuePageRow[]>([]);
  const [total, setTotal] = React.useState(0);
  const [limit, setLimit] = React.useState(50);
  const [offset, setOffset] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [hasRun, setHasRun] = React.useState(false);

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
            style={{ whiteSpace: "normal", wordBreak: "break-all", fontSize: 12, lineHeight: 1.35 }}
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
      render: (n: number) => <Text strong>{n}</Text>,
    },
    {
      title: "Last seen",
      dataIndex: "last_seen",
      width: 110,
      render: (v: string | null) => <span style={{ fontSize: 11 }}>{v || "—"}</span>,
    },
    {
      title: "",
      key: "view",
      width: 88,
      align: "center",
      render: (_: unknown, r: NofollowIssuePageRow) => (
        <Link href={`/content-v1/${encodeURIComponent(r.page_id)}`} target="_blank">
          <Button size="small" type="primary" ghost shape="round">
            View
          </Button>
        </Link>
      ),
    },
  ];

  return (
    <ConfigProvider
      theme={{
        token: {
          colorBgLayout: "#ffffff",
          colorPrimary: "#FF512F",
          colorBorderSecondary: "#eef0f4",
          borderRadiusLG: 12,
          padding: 12,
        },
      }}
    >
      <div style={{ padding: "60px 24px 24px", maxWidth: 1200, margin: "0 auto" }}>
        <div className="hero">
          <Typography.Title level={2} style={{ margin: 0 }}>
            Nofollow issues
          </Typography.Title>
          <Paragraph type="secondary" style={{ marginBottom: 8, maxWidth: 640 }}>
            Lists pages whose latest extract has at least one card where an internal link uses nofollow, or an
            external link is missing nofollow — the same checks as the tags on each page’s detail view.
          </Paragraph>
          <Space wrap>
            <Link href="/content-v1" style={{ fontSize: 13 }}>
              ← Content catalogue
            </Link>
            <span style={{ color: "#d9d9d9" }}>|</span>
            <Link href="/content-v1/utils" style={{ fontSize: 13 }}>
              Content tools
            </Link>
          </Space>
        </div>

        <Card size="small" className="elevate fade-in" style={{ marginTop: 20 }}>
          <Space direction="vertical" size="middle" style={{ width: "100%" }}>
            <Space wrap>
              <Button
                type="primary"
                className="gradient-btn"
                icon={<SearchOutlined />}
                loading={loading}
                onClick={() => void load({ limit, offset: 0 })}
              >
                Scan latest extracts
              </Button>
              <a href={buildNofollowIssuesExportCsvUrl()} target="_blank" rel="noreferrer">
                <Button type="primary" className="gradient-btn" icon={<ExportOutlined />} size="small">
                  Export CSV
                </Button>
              </a>
              {hasRun && !loading && (
                <Text type="secondary">
                  {total === 0 ? "No pages matched." : `${total} page(s) with issues.`}
                </Text>
              )}
            </Space>
            <Text type="secondary" style={{ fontSize: 12, display: "block" }}>
              Export includes all pages with issues (up to 50k), not only the current table page.
            </Text>
            {error ? (
              <Text type="danger">{error}</Text>
            ) : null}
            <Table<NofollowIssuePageRow>
              rowKey="page_id"
              columns={columns}
              dataSource={hasRun ? rows : []}
              loading={loading}
              pagination={false}
              size="small"
              bordered
              locale={{
                emptyText: hasRun ? "No matching pages." : 'Click "Scan latest extracts" to load the list.',
              }}
            />
            {hasRun && total > 0 ? (
              <Pagination
                current={offset / limit + 1}
                pageSize={limit}
                total={total}
                showSizeChanger
                pageSizeOptions={[25, 50, 100, 200] as unknown as number[]}
                onChange={(page, pageSize) => void load({ limit: pageSize, offset: (page - 1) * pageSize })}
              />
            ) : null}
          </Space>
        </Card>
      </div>
    </ConfigProvider>
  );
}
