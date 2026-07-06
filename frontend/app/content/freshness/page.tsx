"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card, Typography, Input, Button, Space, Table, Tag, Tabs, DatePicker, Select,
  Descriptions, message, Empty, Tooltip,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  SearchOutlined, CloudServerOutlined, GlobalOutlined, ReloadOutlined,
  CopyOutlined, LinkOutlined, EyeOutlined, ExportOutlined, DownloadOutlined,
} from "@ant-design/icons";
import dayjs, { Dayjs } from "dayjs";
import relativeTime from "dayjs/plugin/relativeTime";
import { NavBar } from "../page";

dayjs.extend(relativeTime);

const { Text, Title } = Typography;
const { RangePicker } = DatePicker;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

// ─── types ────────────────────────────────────────────────────────────────────

type S3Info = {
  status: "hit" | "miss" | "error";
  bucket?: string | null;
  key?: string;
  last_modified?: string | null;
  size?: number | null;
  detail?: string;
};

type CrawlerInfo = {
  url?: string;
  post_type?: string | null;
  published_date?: string | null;
  last_modified_date?: string | null;
  crawl_date?: string | null;
  html_path?: string | null;
  annotations_count?: number;
} | null;

type Freshness = {
  url: string;
  crawler: CrawlerInfo;
  crawler_configured: boolean;
  s3: S3Info;
};

type UpdatedPage = {
  url: string;
  post_type?: string | null;
  published_date?: string | null;
  last_modified_date?: string | null;
  site_name?: string | null;
  crawl_data?: { htmlPath?: string; crawlDate?: string } | null;
};

// ─── helpers ──────────────────────────────────────────────────────────────────

function fmt(ts?: string | null): string {
  if (!ts) return "—";
  const d = dayjs(ts);
  if (!d.isValid()) return ts;
  return d.format("YYYY-MM-DD HH:mm");
}

function rel(ts?: string | null): string {
  if (!ts) return "";
  const d = dayjs(ts);
  return d.isValid() ? d.fromNow() : "";
}

function s3StatusTag(s: S3Info) {
  if (s.status === "hit") return <Tag color="green">Found in S3</Tag>;
  if (s.status === "miss") return <Tag color="gold">No snapshot</Tag>;
  return <Tag color="red">Error</Tag>;
}

// ─── Tab 1: single-URL freshness ───────────────────────────────────────────────

function UrlFreshness() {
  const [url, setUrl] = React.useState("");
  const [loading, setLoading] = React.useState(false);
  const [data, setData] = React.useState<Freshness | null>(null);
  const [showRender, setShowRender] = React.useState(false);

  const renderSrc =
    data && data.s3.status === "hit"
      ? `${API_BASE}/crawler/s3-html?url=${encodeURIComponent(data.url)}`
      : "";

  const lookup = async () => {
    const u = url.trim();
    if (!u) {
      message.warning("Enter a URL first");
      return;
    }
    setLoading(true);
    setData(null);
    setShowRender(false);
    try {
      const res = await fetch(`${API_BASE}/crawler/page-freshness?url=${encodeURIComponent(u)}`);
      const json = (await res.json()) as Freshness;
      setData(json);
    } catch (e) {
      message.error("Lookup failed");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div>
      <Space.Compact style={{ width: "100%", maxWidth: 720 }}>
        <Input
          placeholder="https://www.forbes.com/advisor/..."
          value={url}
          onChange={(e) => setUrl(e.target.value)}
          onPressEnter={lookup}
          allowClear
        />
        <Button type="primary" icon={<SearchOutlined />} loading={loading} onClick={lookup}>
          Check
        </Button>
      </Space.Compact>

      {data && (
        <>
        <div style={{ marginTop: 20, display: "grid", gap: 16, gridTemplateColumns: "repeat(auto-fit, minmax(340px, 1fr))" }}>
          <Card
            size="small"
            title={<span><CloudServerOutlined /> S3 archive (last scrape written)</span>}
            extra={s3StatusTag(data.s3)}
          >
            {data.s3.status === "hit" ? (
              <Descriptions column={1} size="small">
                <Descriptions.Item label="Last updated">
                  <Text strong>{fmt(data.s3.last_modified)}</Text>{" "}
                  <Text type="secondary">{rel(data.s3.last_modified)}</Text>
                </Descriptions.Item>
                <Descriptions.Item label="Bucket">{data.s3.bucket}</Descriptions.Item>
                <Descriptions.Item label="Key"><Text code style={{ fontSize: 11, wordBreak: "break-all" }}>{data.s3.key}</Text></Descriptions.Item>
                <Descriptions.Item label="Size">{data.s3.size != null ? `${(data.s3.size / 1024).toFixed(0)} KB` : "—"}</Descriptions.Item>
                <Descriptions.Item label="Snapshot">
                  <Space wrap>
                    <Button
                      size="small"
                      type="primary"
                      icon={<EyeOutlined />}
                      onClick={() => setShowRender((v) => !v)}
                    >
                      {showRender ? "Hide render" : "View render"}
                    </Button>
                    <Button size="small" icon={<ExportOutlined />} href={renderSrc} target="_blank" rel="noreferrer">
                      Open in new tab
                    </Button>
                    <Button size="small" icon={<DownloadOutlined />} href={`${renderSrc}&download=true`}>
                      Download HTML
                    </Button>
                  </Space>
                </Descriptions.Item>
              </Descriptions>
            ) : data.s3.status === "miss" ? (
              <Text type="secondary">No archived scrape exists in the bucket for this URL yet.</Text>
            ) : (
              <Text type="danger">Could not read S3 ({data.s3.detail || "access error"}). Check AWS credentials.</Text>
            )}
          </Card>

          <Card
            size="small"
            title={<span><GlobalOutlined /> Crawler record</span>}
            extra={data.crawler?.post_type ? <Tag color="blue">{data.crawler.post_type}</Tag> : undefined}
          >
            {!data.crawler_configured ? (
              <Text type="secondary">Crawler API not configured (CRAWLER_API_TOKEN missing).</Text>
            ) : data.crawler ? (
              <Descriptions column={1} size="small">
                <Descriptions.Item label="Forbes last modified">
                  <Text strong>{fmt(data.crawler.last_modified_date)}</Text>{" "}
                  <Text type="secondary">{rel(data.crawler.last_modified_date)}</Text>
                </Descriptions.Item>
                <Descriptions.Item label="Crawler saw it">{fmt(data.crawler.crawl_date)}</Descriptions.Item>
                <Descriptions.Item label="Published">{fmt(data.crawler.published_date)}</Descriptions.Item>
                <Descriptions.Item label="HTML path">
                  <Text code style={{ fontSize: 11, wordBreak: "break-all" }}>{data.crawler.html_path || "—"}</Text>
                </Descriptions.Item>
              </Descriptions>
            ) : (
              <Text type="secondary">URL not found in the crawler.</Text>
            )}
          </Card>
        </div>

        {showRender && data.s3.status === "hit" && (
          <Card
            size="small"
            style={{ marginTop: 16 }}
            title={<span><EyeOutlined /> Rendered S3 snapshot</span>}
            extra={
              <Space>
                <Text type="secondary" style={{ fontSize: 12 }}>
                  Archived {fmt(data.s3.last_modified)}
                </Text>
                <Button size="small" icon={<ExportOutlined />} href={renderSrc} target="_blank" rel="noreferrer">
                  Open in new tab
                </Button>
              </Space>
            }
          >
            <Text type="secondary" style={{ fontSize: 12, display: "block", marginBottom: 8 }}>
              This is the exact HTML last written to S3 by the scraper, rendered with a
              <Text code style={{ fontSize: 11 }}>&lt;base&gt;</Text> tag so its assets load from forbes.com.
              It is a static snapshot — not the live page.
            </Text>
            <iframe
              src={renderSrc}
              title="S3 archived HTML"
              style={{ width: "100%", height: "70vh", border: "1px solid #E3E6EE", borderRadius: 8, background: "#fff" }}
              sandbox="allow-same-origin allow-popups"
            />
          </Card>
        )}
        </>
      )}
    </div>
  );
}

// ─── Tab 2: updated pages by date range ─────────────────────────────────────────

const SITE_OPTIONS = [
  { value: "advisor", label: "advisor" },
  { value: "health", label: "health" },
  { value: "home", label: "home" },
  { value: "betting", label: "betting" },
];

function UpdatedPages() {
  const [range, setRange] = React.useState<[Dayjs, Dayjs]>([dayjs().subtract(1, "day"), dayjs().subtract(1, "day")]);
  const [site, setSite] = React.useState<string | undefined>(undefined);
  const [loading, setLoading] = React.useState(false);
  const [pages, setPages] = React.useState<UpdatedPage[]>([]);
  const [meta, setMeta] = React.useState<{ start: string; end: string; count: number } | null>(null);

  const run = async (r: [Dayjs, Dayjs] = range, s = site) => {
    setLoading(true);
    try {
      const params = new URLSearchParams({
        start: r[0].format("YYYY-MM-DD"),
        end: r[1].format("YYYY-MM-DD"),
      });
      if (s) params.set("site_name", s);
      const res = await fetch(`${API_BASE}/crawler/updated-pages?${params.toString()}`);
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        message.error(err.error || `Request failed (${res.status})`);
        setPages([]);
        setMeta(null);
        return;
      }
      const json = await res.json();
      setPages(json.pages || []);
      setMeta({ start: json.start, end: json.end, count: json.count });
    } catch (e) {
      message.error("Request failed");
    } finally {
      setLoading(false);
    }
  };

  const preset = (label: string, start: Dayjs, end: Dayjs) => (
    <Button size="small" onClick={() => { setRange([start, end]); run([start, end]); }}>{label}</Button>
  );

  const copyUrls = async () => {
    const txt = pages.map((p) => p.url).join("\n");
    try {
      await navigator.clipboard.writeText(txt);
      message.success(`Copied ${pages.length} URLs`);
    } catch {
      message.error("Copy failed");
    }
  };

  const columns: ColumnsType<UpdatedPage> = [
    {
      title: "URL",
      dataIndex: "url",
      render: (u: string) => (
        <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, wordBreak: "break-all" }}>
          <LinkOutlined /> {u}
        </a>
      ),
    },
    {
      title: "Last modified",
      dataIndex: "last_modified_date",
      width: 190,
      defaultSortOrder: "descend",
      sorter: (a, b) => (a.last_modified_date || "").localeCompare(b.last_modified_date || ""),
      render: (v: string) => (
        <Tooltip title={rel(v)}><span style={{ fontSize: 12 }}>{fmt(v)}</span></Tooltip>
      ),
    },
    {
      title: "Site",
      dataIndex: "site_name",
      width: 100,
      filters: SITE_OPTIONS.map((s) => ({ text: s.label, value: s.value })),
      onFilter: (val, r) => r.site_name === val,
      render: (v: string) => (v ? <Tag>{v}</Tag> : "—"),
    },
    {
      title: "Type",
      dataIndex: "post_type",
      width: 90,
      filters: [
        { text: "SEM", value: "SEM" },
        { text: "SEO", value: "SEO" },
      ],
      onFilter: (val, r) => r.post_type === val,
      render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : "—"),
    },
    {
      title: "Crawled",
      width: 170,
      render: (_: unknown, r: UpdatedPage) => <span style={{ fontSize: 12 }}>{fmt(r.crawl_data?.crawlDate)}</span>,
    },
  ];

  return (
    <div>
      <Space wrap style={{ marginBottom: 12 }}>
        {preset("Yesterday", dayjs().subtract(1, "day"), dayjs().subtract(1, "day"))}
        {preset("Last 24h", dayjs().subtract(1, "day"), dayjs())}
        {preset("Last 7 days", dayjs().subtract(6, "day"), dayjs())}
        {preset("Last 30 days", dayjs().subtract(29, "day"), dayjs())}
        <RangePicker
          value={range}
          onChange={(v) => v && v[0] && v[1] && setRange([v[0], v[1]])}
          allowClear={false}
        />
        <Select
          placeholder="All sites"
          allowClear
          style={{ width: 140 }}
          options={SITE_OPTIONS}
          value={site}
          onChange={(v) => setSite(v)}
        />
        <Button type="primary" icon={<ReloadOutlined />} loading={loading} onClick={() => run()}>
          Fetch
        </Button>
      </Space>

      {meta && (
        <div style={{ marginBottom: 8, display: "flex", alignItems: "center", gap: 12 }}>
          <Text type="secondary">
            {meta.count} page{meta.count === 1 ? "" : "s"} updated {meta.start === meta.end ? meta.start : `${meta.start} → ${meta.end}`}
          </Text>
          {pages.length > 0 && (
            <Button size="small" icon={<CopyOutlined />} onClick={copyUrls}>Copy URLs</Button>
          )}
        </div>
      )}

      <Table
        rowKey="url"
        size="small"
        loading={loading}
        columns={columns}
        dataSource={pages}
        pagination={{ pageSize: 50, showSizeChanger: true, size: "small" }}
        locale={{ emptyText: <Empty description={meta ? "No updated pages in this range" : "Pick a range and Fetch"} /> }}
      />
    </div>
  );
}

// ─── page ──────────────────────────────────────────────────────────────────────

export default function FreshnessPage() {
  return (
    <div style={{ maxWidth: 1280, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="freshness" />
      <Title level={3} style={{ marginTop: 8 }}>Page freshness</Title>
      <Text type="secondary">
        Check when a page was last scraped into S3, and list pages the crawler saw updated in a date range.
      </Text>
      <Card style={{ marginTop: 16 }}>
        <Tabs
          items={[
            { key: "url", label: <span><CloudServerOutlined /> By URL (S3 last scrape)</span>, children: <UrlFreshness /> },
            { key: "range", label: <span><GlobalOutlined /> Updated pages (by date)</span>, children: <UpdatedPages /> },
          ]}
        />
      </Card>
    </div>
  );
}
