"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import {
  Card,
  Typography,
  Table,
  Input,
  Select,
  Space,
  Button,
  Spin,
  DatePicker,
  Modal,
  List,
  Switch,
  Tag,
  Tooltip,
} from "antd";
import { SearchOutlined, ExportOutlined, LeftOutlined, RightOutlined, ReloadOutlined } from "@ant-design/icons";
import dayjs, { Dayjs } from "dayjs";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";

const { Title, Text } = Typography;

type Row = {
  brand: string;
  brand_id?: string | null;
  canonical_brand?: string | null;
  vertical: string | null;
  category: string | null;
  publisher: string;
  start_date: string | null;
  end_date: string | null;
  last_seen_date: string | null;
  pages: number;
  pages_with_ads: number;
  sem_active: boolean;
  network?: string | null;
};

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";
const CACHE_TTL_MS = 30 * 60 * 1000; // 30 minutes
const CACHE_PREFIX = "brand-coverage:";

function readCache(key: string): { items: Row[] } | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = sessionStorage.getItem(CACHE_PREFIX + key);
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed?.timestamp || Date.now() - parsed.timestamp > CACHE_TTL_MS) {
      sessionStorage.removeItem(CACHE_PREFIX + key);
      return null;
    }
    return { items: parsed.items };
  } catch {
    return null;
  }
}

function writeCache(key: string, items: Row[]) {
  if (typeof window === "undefined") return;
  try {
    sessionStorage.setItem(CACHE_PREFIX + key, JSON.stringify({ timestamp: Date.now(), items }));
  } catch {
    // Quota or serialisation failure — ignore, just won't cache.
  }
}

export default function BrandCoveragePage() {
  const [allRows, setAllRows] = React.useState<Row[]>([]); // base dataset from server
  const [loading, setLoading] = React.useState(false);
  const [publisher, setPublisher] = React.useState<string | undefined>();
  const [vertical, setVertical] = React.useState<string | undefined>();
  const [brandSearch, setBrandSearch] = React.useState<string>("");
  const [month, setMonth] = React.useState<Dayjs | null>(null);
  const [lastSeenDays, setLastSeenDays] = React.useState<number | undefined>(undefined);
  // Server-side filter: show brands with no Google Ads activity at all.
  // Hidden by default; togglable. Sent to the backend so the SEM-purist
  // exclusion logic happens server-side.
  const [includeInactive, setIncludeInactive] = React.useState<boolean>(false);
  const [modalOpen, setModalOpen] = React.useState(false);
  const [modalLoading, setModalLoading] = React.useState(false);
  const [modalTitle, setModalTitle] = React.useState("");
  const [modalUrls, setModalUrls] = React.useState<
    {
      url: string;
      page_id: string | null;
      first_seen: string | null;
      last_seen: string | null;
      first_traffic_date: string | null;
      last_traffic_date: string | null;
      total_clicks: number;
      sem_active: boolean;
    }[]
  >([]);

  // Fetch base dataset — re-runs when publisher OR includeInactive changes,
  // since both affect what the server returns. (vertical/brandSearch/month
  // are still applied client-side over the cached set.)
  const fetchData = React.useCallback(async (forceRefresh = false) => {
    const params = new URLSearchParams();
    if (publisher) params.set("publisher", publisher);
    if (includeInactive) params.set("include_inactive", "true");
    const cacheKey = params.toString();

    if (!forceRefresh) {
      const cached = readCache(cacheKey);
      if (cached) {
        setAllRows(cached.items);
        return;
      }
    } else if (typeof window !== "undefined") {
      sessionStorage.removeItem("brand-coverage:" + cacheKey);
    }

    if (forceRefresh) params.set("force_refresh", "true");

    setLoading(true);
    try {
      const res = await axios.get<{ items: Row[]; total: number }>(
        `${API_BASE}/reports/brand-coverage?${params.toString()}`,
        { timeout: 600000 }
      );
      setAllRows(res.data.items);
      writeCache(cacheKey, res.data.items);
    } catch (e) {
      console.error("Brand coverage fetch failed:", e);
      setAllRows([]);
    } finally {
      setLoading(false);
    }
  }, [publisher, includeInactive]);

  React.useEffect(() => {
    fetchData();
  }, [fetchData]);

  // Apply non-scope filters client-side over the base dataset.
  const rows = React.useMemo(() => {
    let result = allRows;
    if (vertical) {
      result = result.filter((r) => (r.vertical || "") === vertical);
    }
    if (brandSearch) {
      const q = brandSearch.toLowerCase();
      result = result.filter((r) => (r.brand || "").toLowerCase().includes(q));
    }
    if (month) {
      const monthStart = month.startOf("month");
      const monthEnd = month.endOf("month");
      result = result.filter((r) => {
        // Inactive brands have null dates. When includeInactive is on, keep
        // them visible regardless of the month filter (they'll show with
        // sem_active=false and the UI will flag them).
        if (!r.sem_active) return includeInactive;
        if (!r.start_date) return false;
        const start = dayjs(r.start_date);
        if (!start.isValid() || start.isAfter(monthEnd)) return false;
        if (r.end_date) {
          const end = dayjs(r.end_date);
          if (end.isValid() && end.isBefore(monthStart)) return false;
        }
        return true;
      });
    }
    if (lastSeenDays && lastSeenDays > 0) {
      const cutoff = dayjs().subtract(lastSeenDays, "day");
      result = result.filter((r) => {
        if (!r.end_date) return false;
        const ls = dayjs(r.end_date);
        return ls.isValid() && ls.isAfter(cutoff);
      });
    }
    return result;
  }, [allRows, vertical, brandSearch, month, lastSeenDays, includeInactive]);

  const publisherOptions = React.useMemo(
    () => Array.from(new Set(allRows.map((r) => r.publisher))).filter(Boolean).sort(),
    [allRows]
  );
  const verticalOptions = React.useMemo(
    () => Array.from(new Set(allRows.map((r) => r.vertical || ""))).filter(Boolean).sort(),
    [allRows]
  );

  const formatDate = (v: string | null | undefined) => {
    if (!v) return null;
    const d = dayjs(v);
    if (!d.isValid()) return null;
    return d.format("DD/MM/YY");
  };

  const columns: ColumnsType<Row> = [
    { title: "Brand", dataIndex: "brand", key: "brand", sorter: (a, b) => (a.brand || "").localeCompare(b.brand || "") },
    {
      title: "Brand ID",
      dataIndex: "brand_id",
      key: "brand_id",
      sorter: (a, b) => (a.brand_id || "").localeCompare(b.brand_id || ""),
      render: (v: string | null | undefined) =>
        v ? (
          <Tooltip title="Canonical Product Catalogue brandIdentifier">
            <Text code copyable={{ text: v }} style={{ fontSize: 12 }}>{v}</Text>
          </Tooltip>
        ) : (
          <Text type="secondary">—</Text>
        ),
    },
    {
      title: "Canonical Brand",
      dataIndex: "canonical_brand",
      key: "canonical_brand",
      sorter: (a, b) =>
        (a.canonical_brand || a.brand || "").localeCompare(b.canonical_brand || b.brand || ""),
      render: (v: string | null | undefined, row: Row) =>
        v ? (
          <Tooltip title="Canonical Product Catalogue brand name (resolved from product ID)">
            <Text>{v}</Text>
          </Tooltip>
        ) : (
          <Tooltip title="No Product Catalogue match — showing page-extracted brand">
            <Text type="secondary">{row.brand || "—"}</Text>
          </Tooltip>
        ),
    },
    { title: "Vertical", dataIndex: "vertical", key: "vertical" },
    { title: "Category", dataIndex: "category", key: "category" },
    { title: "Publisher", dataIndex: "publisher", key: "publisher" },
    {
      title: "Start Date",
      dataIndex: "start_date",
      key: "start_date",
      render: (v: string | null) => formatDate(v) || <Text type="secondary">—</Text>,
    },
    {
      title: "Last Active",
      dataIndex: "end_date",
      key: "end_date",
      sorter: (a, b) => {
        const ax = a.end_date ? dayjs(a.end_date).valueOf() : 0;
        const bx = b.end_date ? dayjs(b.end_date).valueOf() : 0;
        return ax - bx;
      },
      render: (v: string | null) => {
        if (!v) return <Text type="secondary">—</Text>;
        const d = dayjs(v);
        if (!d.isValid()) return <Text type="secondary">—</Text>;
        const stale = dayjs().diff(d, "day") > 30;
        return (
          <span>
            {d.format("DD/MM/YY")}{" "}
            {stale && <Text type="warning" style={{ fontSize: 11 }}>· Ended</Text>}
          </span>
        );
      },
    },
    {
      title: "Network",
      dataIndex: "network",
      key: "network",
      sorter: (a, b) => (a.network || "").localeCompare(b.network || ""),
      render: (n: string | null | undefined) => n || <Text type="secondary">—</Text>,
    },
    {
      title: "Pages",
      dataIndex: "pages",
      key: "pages",
      sorter: (a, b) => a.pages - b.pages,
      defaultSortOrder: "descend",
      render: (count: number, record: Row) => (
        <Tooltip
          title={
            record.pages_with_ads < record.pages
              ? `${record.pages_with_ads} of ${record.pages} pages have ads activity`
              : undefined
          }
        >
          <Button type="link" style={{ padding: 0 }} onClick={() => openPagesModal(record)}>
            {record.pages_with_ads < record.pages
              ? `${record.pages_with_ads} / ${record.pages}`
              : count}
          </Button>
        </Tooltip>
      ),
    },
  ];

  const handleExport = () => {
    const params = new URLSearchParams();
    if (publisher) params.set("publisher", publisher);
    if (vertical) params.set("vertical", vertical);
    if (brandSearch) params.set("brand_search", brandSearch);
    if (month) params.set("month", month.format("YYYY-MM"));
    if (includeInactive) params.set("include_inactive", "true");
    window.location.href = `${API_BASE}/reports/brand-coverage.csv?${params.toString()}`;
  };

  const shiftMonth = (delta: number) => {
    setMonth((current) => (current || dayjs()).add(delta, "month"));
  };

  const openPagesModal = async (row: Row) => {
    setModalTitle(`${row.brand} — ${row.publisher}${row.vertical ? ` / ${row.vertical}` : ""}${row.category ? ` / ${row.category}` : ""}`);
    setModalUrls([]);
    setModalOpen(true);
    setModalLoading(true);
    try {
      const params = new URLSearchParams();
      params.set("brand", row.brand);
      params.set("publisher", row.publisher);
      // Always send vertical/category (empty string if null) so backend matches the same group
      params.set("vertical", row.vertical || "");
      params.set("category", row.category || "");
      // Intentionally no `month` — modal shows ALL pages, sorted by ads activity.
      const res = await axios.get<{
        items: {
          url: string;
          page_id: string | null;
          first_seen: string | null;
          last_seen: string | null;
          first_traffic_date: string | null;
          last_traffic_date: string | null;
          total_clicks: number;
          sem_active: boolean;
        }[];
      }>(
        `${API_BASE}/reports/brand-coverage/pages?${params.toString()}`,
        { timeout: 300000 }
      );
      setModalUrls(res.data.items);
    } catch (e) {
      console.error("Pages fetch failed:", e);
    } finally {
      setModalLoading(false);
    }
  };

  return (
    <div style={{ maxWidth: 1280, margin: "0 auto", padding: "32px 24px 24px" }}>
      <div style={{ marginBottom: 24 }}>
        <Title level={2} style={{ margin: 0 }}>Brand Coverage Report</Title>
        <Text type="secondary">
          Brands grouped by publisher, vertical and network. Start &amp; end dates derived from
          historical crawl data — End Date is N/A while the brand still appears on a current page.
        </Text>
        <div className="title-accent" />
      </div>

      <Card
        size="small"
        className="elevate fade-in"
        style={{ marginBottom: 12 }}
        title={
          <Space style={{ width: "100%", justifyContent: "space-between" }}>
            <Space size={12} align="center">
              <span>Filters</span>
              <Text type="secondary" style={{ fontWeight: 400, fontSize: 13 }}>
                {month
                  ? `Brands active during ${month.format("MMMM YYYY")}`
                  : "Showing all-time"} · {rows.length.toLocaleString()} rows
              </Text>
            </Space>
            <Space size={8}>
              <Button size="small" icon={<ReloadOutlined />} onClick={() => fetchData(true)} loading={loading}>
                Refresh
              </Button>
              <Button size="small" type="primary" className="gradient-btn" icon={<ExportOutlined />} onClick={handleExport}>
                Export CSV
              </Button>
            </Space>
          </Space>
        }
      >
        <Space wrap style={{ marginBottom: 8 }}>
          <Space.Compact>
            <Button icon={<LeftOutlined />} onClick={() => shiftMonth(-1)} />
            <DatePicker
              picker="month"
              value={month}
              onChange={(v) => setMonth(v)}
              placeholder="All time"
              allowClear
              style={{ width: 180 }}
            />
            <Button icon={<RightOutlined />} onClick={() => shiftMonth(1)} />
          </Space.Compact>
        </Space>
        <br />
        <Space wrap size={8}>
          <Input
            placeholder="Search brand"
            prefix={<SearchOutlined />}
            value={brandSearch}
            onChange={(e) => setBrandSearch(e.target.value)}
            allowClear
            style={{ width: 220 }}
          />
          <Select
            className={publisher ? "gradient-border" : undefined}
            placeholder="Publisher"
            allowClear
            value={publisher}
            onChange={setPublisher}
            style={{ width: 180 }}
            options={publisherOptions.map((p) => ({ label: p, value: p }))}
          />
          <Select
            className={vertical ? "gradient-border" : undefined}
            placeholder="Vertical"
            allowClear
            value={vertical}
            onChange={setVertical}
            style={{ width: 200 }}
            options={verticalOptions.map((v) => ({ label: v, value: v }))}
          />
          <Select
            className={lastSeenDays ? "gradient-border" : undefined}
            placeholder="Last seen within"
            value={lastSeenDays}
            onChange={(v) => setLastSeenDays(v)}
            allowClear
            style={{ width: 180 }}
            options={[
              { label: "Last 7 days", value: 7 },
              { label: "Last 14 days", value: 14 },
              { label: "Last 30 days", value: 30 },
              { label: "Last 60 days", value: 60 },
              { label: "Last 90 days", value: 90 },
            ]}
          />
          <Tooltip title="Brands with no Google Ads activity are hidden by default. Toggle on to see them with an Inactive tag.">
            <Space size={6} align="center">
              <Switch
                size="small"
                checked={includeInactive}
                onChange={setIncludeInactive}
              />
              <Text type="secondary" style={{ fontSize: 13 }}>
                Show SEM-inactive brands
              </Text>
            </Space>
          </Tooltip>
        </Space>
      </Card>

      <Card size="small" className="elevate fade-in">
        {loading && <div className="loading-bar" />}
        <Spin spinning={loading}>
          <Table
            rowKey={(r) => `${r.brand}|${r.publisher}|${r.vertical}|${r.category}|${r.network || ""}`}
            columns={columns}
            dataSource={rows}
            pagination={{ pageSize: 50, showSizeChanger: true, size: "small" }}
            size="small"
          />
        </Spin>
      </Card>

      <Modal
        open={modalOpen}
        title={modalTitle}
        onCancel={() => setModalOpen(false)}
        footer={null}
        width={840}
      >
        <Spin spinning={modalLoading}>
          <Text type="secondary" style={{ fontSize: 12, display: "block", marginBottom: 8 }}>
            Pages ordered by most recent SEM activity. &quot;Ads active&quot; reflects Google Ads
            paid traffic to the URL; &quot;Crawled&quot; reflects when our catalogue last saw the
            brand listed on the page (the two can disagree — a brand can stay on a page after
            ads stop).
          </Text>
          <List
            size="small"
            dataSource={modalUrls}
            locale={{ emptyText: modalLoading ? "Loading…" : "No URLs found" }}
            renderItem={(item) => (
              <List.Item>
                <Space direction="vertical" size={4} style={{ width: "100%" }}>
                  <Space size={8} align="center" style={{ flexWrap: "wrap" }}>
                    {item.sem_active ? (
                      <Tag color="green" style={{ marginInlineEnd: 0 }}>SEM</Tag>
                    ) : (
                      <Tag color="default" style={{ marginInlineEnd: 0 }}>No ads</Tag>
                    )}
                    <a href={item.url} target="_blank" rel="noopener noreferrer" style={{ wordBreak: "break-all" }}>
                      {item.url}
                    </a>
                  </Space>
                  <Space size="middle" wrap>
                    {item.page_id && (
                      <a href={`/catalogue/page/${item.page_id}`} target="_blank" rel="noopener noreferrer" style={{ fontSize: 12 }}>
                        View latest report →
                      </a>
                    )}
                    {item.sem_active ? (
                      <Text style={{ fontSize: 12 }}>
                        Ads active: {formatDate(item.first_traffic_date) || "—"} → {formatDate(item.last_traffic_date) || "—"}
                        {item.total_clicks > 0 && (
                          <Text type="secondary" style={{ fontSize: 12 }}> · {item.total_clicks.toLocaleString()} clicks</Text>
                        )}
                      </Text>
                    ) : (
                      <Text type="secondary" style={{ fontSize: 12 }}>
                        No SEM activity in our window (since Sep 2025)
                      </Text>
                    )}
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      Crawled: {formatDate(item.first_seen) || "—"} → {formatDate(item.last_seen) || "—"}
                    </Text>
                  </Space>
                </Space>
              </List.Item>
            )}
          />
        </Spin>
      </Modal>
    </div>
  );
}
