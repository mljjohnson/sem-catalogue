"use client";

import React from "react";
import {
  Card,
  Row,
  Col,
  Typography,
  Select,
  Segmented,
  Button,
  Space,
  Checkbox,
  Collapse,
  Spin,
  Alert,
  Empty,
  Table,
  Tag,
} from "antd";
import {
  FileTextOutlined,
  UserOutlined,
  ClockCircleOutlined,
  BarChartOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import {
  ResponsiveContainer,
  LineChart,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  Line,
} from "recharts";

import {
  fetchAdoptionData,
  fetchAdoptionEvents,
  fetchAdoptionPageBreakdown,
  type AdoptionTimePoint,
  type AdoptionResponse,
  type AdoptionEvent,
  type AdoptionPageBreakdown,
  type Granularity,
  type DateRange,
  type CatalogueSurface,
} from "@/src/lib/adoption";

const CATALOGUE_SURFACE_OPTIONS: { label: string; value: CatalogueSurface }[] = [
  { label: "All", value: "all" },
  { label: "SEM Catalogue", value: "sem" },
  { label: "Content Catalogue", value: "content" },
];

const SURFACE_TAG: Record<string, { color: string; label: string }> = {
  sem: { color: "orange", label: "SEM" },
  content: { color: "blue", label: "Content" },
  other: { color: "default", label: "Other" },
};

function catalogueSurfaceToRoutePrefix(surface: CatalogueSurface): string | undefined {
  if (surface === "sem") return "/sem";
  if (surface === "content") return "/content";
  return undefined;
}

const { Title, Text } = Typography;

const GRANULARITY_OPTIONS: { label: string; value: Granularity }[] = [
  { label: "Daily", value: "daily" },
  { label: "Weekly", value: "weekly" },
  { label: "Monthly", value: "monthly" },
];

const DATE_RANGE_OPTIONS: { label: string; value: DateRange }[] = [
  { label: "Last 7 days", value: "7d" },
  { label: "Current month", value: "month" },
  { label: "Last 3 months", value: "3m" },
  { label: "Last 6 months", value: "6m" },
  { label: "Last year", value: "year" },
  { label: "All time", value: "all" },
];

type ActiveMetric = "pagesViewed" | "uniqueUsers" | "hoursSaved";

const METRIC_LABELS: Record<ActiveMetric, string> = {
  pagesViewed: "Pages Viewed",
  uniqueUsers: "Unique Users",
  hoursSaved: "Hours Saved",
};

function getAverageLabel(granularity: Granularity): string {
  if (granularity === "daily") return "Avg Page Views/Day";
  if (granularity === "weekly") return "Avg Page Views/Week";
  return "Avg Page Views/Month";
}

function formatNumber(value: number): string {
  return value.toLocaleString(undefined, { maximumFractionDigits: 1 });
}

function formatDateTime(value: string | null): string {
  if (!value) return "—";
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? value : d.toLocaleString();
}

export default function PageViewsDashboard() {
  const [granularity, setGranularity] = React.useState<Granularity>("weekly");
  const [dateRange, setDateRange] = React.useState<DateRange>("3m");
  const [selectedUser, setSelectedUser] = React.useState<string | null>(null);
  const [excludeDevUsers, setExcludeDevUsers] = React.useState(false);
  const [catalogueSurface, setCatalogueSurface] = React.useState<CatalogueSurface>("all");
  const [activeMetric, setActiveMetric] =
    React.useState<ActiveMetric>("pagesViewed");

  const [data, setData] = React.useState<AdoptionResponse | null>(null);
  const [events, setEvents] = React.useState<AdoptionEvent[]>([]);
  const [eventsTotal, setEventsTotal] = React.useState(0);
  const [eventsPage, setEventsPage] = React.useState(1);
  const [pageBreakdown, setPageBreakdown] = React.useState<AdoptionPageBreakdown[]>([]);
  const [loading, setLoading] = React.useState<boolean>(true);
  const [error, setError] = React.useState<string | null>(null);

  const eventsPageSize = 25;

  const hasActiveFilters =
    selectedUser !== null ||
    dateRange !== "3m" ||
    granularity !== "weekly" ||
    excludeDevUsers ||
    catalogueSurface !== "all";

  const loadData = React.useCallback(async () => {
    try {
      setLoading(true);
      setError(null);
      const routePrefix = catalogueSurfaceToRoutePrefix(catalogueSurface);
      const filterParams = {
        dateRange,
        userName: selectedUser ?? undefined,
        excludeDevUsers,
        routePrefix,
      };
      const [resp, eventsResp, breakdownResp] = await Promise.all([
        fetchAdoptionData({
          granularity,
          ...filterParams,
        }),
        fetchAdoptionEvents({
          ...filterParams,
          limit: eventsPageSize,
          offset: (eventsPage - 1) * eventsPageSize,
        }),
        fetchAdoptionPageBreakdown({
          ...filterParams,
          limit: 30,
        }),
      ]);
      setData(resp);
      setEvents(eventsResp.items);
      setEventsTotal(eventsResp.total);
      setPageBreakdown(breakdownResp.items);
    } catch (e: unknown) {
      const message =
        e instanceof Error ? e.message : "Failed to load adoption data.";
      setError(message);
      setData(null);
      setEvents([]);
      setEventsTotal(0);
      setPageBreakdown([]);
    } finally {
      setLoading(false);
    }
  }, [granularity, dateRange, selectedUser, excludeDevUsers, catalogueSurface, eventsPage]);

  React.useEffect(() => {
    void loadData();
  }, [loadData]);

  React.useEffect(() => {
    setEventsPage(1);
  }, [dateRange, selectedUser, excludeDevUsers, granularity, catalogueSurface]);

  const handleClearFilters = () => {
    setGranularity("weekly");
    setDateRange("3m");
    setSelectedUser(null);
    setExcludeDevUsers(false);
    setCatalogueSurface("all");
    setEventsPage(1);
  };

  const eventColumns: ColumnsType<AdoptionEvent> = [
    {
      title: "When",
      dataIndex: "viewedAt",
      key: "viewedAt",
      width: 180,
      render: (v: string | null) => formatDateTime(v),
    },
    {
      title: "User",
      key: "user",
      render: (_: unknown, row: AdoptionEvent) => (
        <div>
          <div>{row.userName || "Unknown"}</div>
          {row.userEmail ? (
            <Text type="secondary" style={{ fontSize: 12 }}>{row.userEmail}</Text>
          ) : null}
        </div>
      ),
    },
    {
      title: "Catalogue",
      dataIndex: "surface",
      key: "surface",
      width: 100,
      render: (surface: AdoptionEvent["surface"]) => {
        const tag = SURFACE_TAG[surface || "other"] ?? SURFACE_TAG.other;
        return <Tag color={tag.color}>{tag.label}</Tag>;
      },
    },
    {
      title: "Page viewed",
      dataIndex: "pageLabel",
      key: "pageLabel",
      render: (label: string, row: AdoptionEvent) => (
        <div>
          <div>{label}</div>
          {row.routePath ? (
            <Text type="secondary" style={{ fontSize: 12 }}>/catalogue{row.routePath}</Text>
          ) : null}
        </div>
      ),
    },
  ];

  const breakdownColumns: ColumnsType<AdoptionPageBreakdown> = [
    {
      title: "Page",
      dataIndex: "pageLabel",
      key: "pageLabel",
      render: (label: string, row: AdoptionPageBreakdown) => (
        <div>
          <div>{label}</div>
          {row.routePath ? (
            <Text type="secondary" style={{ fontSize: 12 }}>/catalogue{row.routePath}</Text>
          ) : null}
        </div>
      ),
    },
    {
      title: "Views",
      dataIndex: "views",
      key: "views",
      align: "right",
      width: 90,
      render: (v: number) => formatNumber(v),
    },
    {
      title: "Unique users",
      dataIndex: "uniqueUsers",
      key: "uniqueUsers",
      align: "right",
      width: 110,
      render: (v: number) => formatNumber(v),
    },
  ];

  const columns: ColumnsType<AdoptionTimePoint> = [
    { title: "Period", dataIndex: "period", key: "period" },
    {
      title: "Pages Viewed",
      dataIndex: "pagesViewed",
      key: "pagesViewed",
      align: "right",
      render: (v: number) => formatNumber(v),
    },
    {
      title: "Unique Users",
      dataIndex: "uniqueUsers",
      key: "uniqueUsers",
      align: "right",
      render: (v: number) => formatNumber(v),
    },
    {
      title: "Hours Saved",
      dataIndex: "hoursSaved",
      key: "hoursSaved",
      align: "right",
      render: (v: number) => formatNumber(v),
    },
  ];

  const timeSeries = data?.timeSeries ?? [];
  const summary = data?.summary;

  return (
    <div style={{ padding: "60px 24px 24px", maxWidth: 1200, margin: "0 auto" }}>
      <div style={{ marginBottom: 24, textAlign: "left" }}>
        <Title level={2} style={{ marginBottom: 4 }}>
          Page Views
        </Title>
        <Text type="secondary">
          Track engagement across SEM Catalogue and Content Catalogue (includes legacy /sem-catalogue paths).
        </Text>
      </div>

      <Card
        className="elevate fade-in"
        size="small"
        style={{ marginBottom: 16 }}
        title="Filters"
        extra={
          <Space>
            <Button
              type="default"
              icon={<ReloadOutlined />}
              size="small"
              onClick={() => void loadData()}
            >
              Refresh
            </Button>
            {hasActiveFilters && (
              <Button type="link" size="small" onClick={handleClearFilters}>
                Clear filters
              </Button>
            )}
          </Space>
        }
      >
        <Row gutter={[16, 12]} align="middle">
          <Col xs={24}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              Catalogue
            </Text>
            <div style={{ marginTop: 4 }}>
              <Segmented
                size="middle"
                value={catalogueSurface}
                onChange={(v) => setCatalogueSurface(v as CatalogueSurface)}
                options={CATALOGUE_SURFACE_OPTIONS}
              />
            </div>
          </Col>

          <Col xs={24} sm={12} md={8}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              Date range
            </Text>
            <Select
              size="middle"
              style={{ width: "100%", marginTop: 4 }}
              value={dateRange}
              options={DATE_RANGE_OPTIONS}
              onChange={setDateRange}
            />
          </Col>

          <Col xs={24} sm={12} md={8}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              User
            </Text>
            <Select
              size="middle"
              style={{ width: "100%", marginTop: 4 }}
              allowClear
              placeholder="All users"
              value={selectedUser ?? undefined}
              onChange={(value) => setSelectedUser(value ?? null)}
              options={(data?.uniqueUsersList ?? []).map((u) => ({
                label: u,
                value: u,
              }))}
              showSearch
              optionFilterProp="label"
            />
          </Col>

          <Col xs={24} sm={24} md={8}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              Granularity
            </Text>
            <div style={{ marginTop: 4 }}>
              <Segmented
                size="middle"
                value={granularity}
                onChange={(v) => setGranularity(v as Granularity)}
                options={GRANULARITY_OPTIONS}
              />
            </div>
          </Col>
        </Row>

        <Collapse
          bordered={false}
          style={{ marginTop: 12 }}
          size="small"
          items={[
            {
              key: "advanced",
              label: (
                <Text type="secondary" style={{ fontSize: 12 }}>
                  Advanced
                </Text>
              ),
              children: (
                <Space direction="vertical">
                  <Checkbox
                    checked={excludeDevUsers}
                    onChange={(e) => setExcludeDevUsers(e.target.checked)}
                  >
                    Exclude development/test users
                  </Checkbox>
                </Space>
              ),
            },
          ]}
        />
      </Card>

      {error && (
        <Alert
          type="error"
          showIcon
          message="Failed to load adoption data"
          description={error}
          style={{ marginBottom: 16 }}
          action={
            <Button
              size="small"
              onClick={() => {
                setError(null);
                void loadData();
              }}
            >
              Try again
            </Button>
          }
        />
      )}

      {loading ? (
        <div
          style={{
            padding: 48,
            display: "flex",
            justifyContent: "center",
            alignItems: "center",
          }}
        >
          <Space direction="vertical" align="center">
            <Spin size="large" />
            <Text type="secondary">Loading adoption data...</Text>
          </Space>
        </div>
      ) : (
        <>
          <Row gutter={[16, 16]} style={{ marginBottom: 16 }}>
            <Col xs={24} sm={12} md={6}>
              <Card size="small">
                <Space align="start">
                  <div
                    style={{
                      width: 28,
                      height: 28,
                      borderRadius: "999px",
                      background:
                        "linear-gradient(135deg, #F7971E 0%, #FF512F 50%, #DD2476 100%)",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      color: "#fff",
                    }}
                  >
                    <FileTextOutlined />
                  </div>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      Total Page Views
                    </Text>
                    <div
                      style={{
                        fontSize: 20,
                        fontWeight: 700,
                        lineHeight: 1.2,
                      }}
                    >
                      {formatNumber(summary?.totalPageViews ?? 0)}
                    </div>
                  </div>
                </Space>
              </Card>
            </Col>

            <Col xs={24} sm={12} md={6}>
              <Card size="small">
                <Space align="start">
                  <div
                    style={{
                      width: 28,
                      height: 28,
                      borderRadius: "999px",
                      background: "#EEF2FF",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      color: "#4F46E5",
                    }}
                  >
                    <UserOutlined />
                  </div>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      Unique Users
                    </Text>
                    <div
                      style={{
                        fontSize: 20,
                        fontWeight: 700,
                        lineHeight: 1.2,
                      }}
                    >
                      {formatNumber(summary?.uniqueUsers ?? 0)}
                    </div>
                  </div>
                </Space>
              </Card>
            </Col>

            <Col xs={24} sm={12} md={6}>
              <Card size="small">
                <Space align="start">
                  <div
                    style={{
                      width: 28,
                      height: 28,
                      borderRadius: "999px",
                      background: "#ECFEFF",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      color: "#0891B2",
                    }}
                  >
                    <ClockCircleOutlined />
                  </div>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      Hours Saved
                    </Text>
                    <div
                      style={{
                        fontSize: 20,
                        fontWeight: 700,
                        lineHeight: 1.2,
                      }}
                    >
                      {formatNumber(summary?.hoursSaved ?? 0)}
                    </div>
                  </div>
                </Space>
              </Card>
            </Col>

            <Col xs={24} sm={12} md={6}>
              <Card size="small">
                <Space align="start">
                  <div
                    style={{
                      width: 28,
                      height: 28,
                      borderRadius: "999px",
                      background: "#FEF9C3",
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      color: "#CA8A04",
                    }}
                  >
                    <BarChartOutlined />
                  </div>
                  <div>
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      {getAverageLabel(granularity)}
                    </Text>
                    <div
                      style={{
                        fontSize: 20,
                        fontWeight: 700,
                        lineHeight: 1.2,
                      }}
                    >
                      {formatNumber(summary?.avgPageViewsPerPeriod ?? 0)}
                    </div>
                  </div>
                </Space>
              </Card>
            </Col>
          </Row>

          <Card
            className="elevate fade-in"
            size="small"
            style={{ marginBottom: 16 }}
            title="Usage over time"
            extra={
              <Segmented
                size="small"
                value={activeMetric}
                onChange={(v) => setActiveMetric(v as ActiveMetric)}
                options={[
                  { label: "Pages Viewed", value: "pagesViewed" },
                  { label: "Unique Users", value: "uniqueUsers" },
                  { label: "Hours Saved", value: "hoursSaved" },
                ]}
              />
            }
          >
            {timeSeries.length === 0 ? (
              <div style={{ height: 260, display: "flex", alignItems: "center" }}>
                <Empty
                  description={
                    <span>
                      No data available.{" "}
                      <Text type="secondary">Try adjusting your filters.</Text>
                    </span>
                  }
                />
              </div>
            ) : (
              <div style={{ width: "100%", height: 260 }}>
                <ResponsiveContainer>
                  <LineChart data={timeSeries} margin={{ left: 4, right: 16 }}>
                    <CartesianGrid strokeDasharray="3 3" vertical={false} />
                    <XAxis
                      dataKey="period"
                      tickLine={false}
                      axisLine={false}
                      tickMargin={8}
                    />
                    <YAxis
                      tickLine={false}
                      axisLine={false}
                      tickMargin={8}
                      allowDecimals={false}
                    />
                    <Tooltip
                      formatter={(value: unknown) =>
                        typeof value === "number"
                          ? formatNumber(value)
                          : String(value ?? "")
                      }
                      labelFormatter={(label) => String(label)}
                    />
                    <Line
                      type="monotone"
                      dataKey={activeMetric}
                      name={METRIC_LABELS[activeMetric]}
                      stroke="#FF512F"
                      strokeWidth={2}
                      dot={{ r: 3 }}
                      activeDot={{ r: 5 }}
                    />
                  </LineChart>
                </ResponsiveContainer>
              </div>
            )}
          </Card>

          <Card className="elevate fade-in" size="small" title="Breakdown by period">
            {timeSeries.length === 0 ? (
              <Empty
                description={
                  <span>
                    No data available.{" "}
                    <Text type="secondary">Try adjusting your filters.</Text>
                  </span>
                }
              />
            ) : (
              <Table<AdoptionTimePoint>
                size="small"
                columns={columns}
                dataSource={timeSeries}
                rowKey="period"
                pagination={false}
                bordered={false}
                summary={() => {
                  if (!summary) return null;
                  return (
                    <Table.Summary>
                      <Table.Summary.Row>
                        <Table.Summary.Cell index={0}>
                          <Text strong>Total</Text>
                        </Table.Summary.Cell>
                        <Table.Summary.Cell index={1} align="right">
                          <Text strong>
                            {formatNumber(summary.totalPageViews)}
                          </Text>
                        </Table.Summary.Cell>
                        <Table.Summary.Cell index={2} align="right">
                          <Text strong>{formatNumber(summary.uniqueUsers)}</Text>
                        </Table.Summary.Cell>
                        <Table.Summary.Cell index={3} align="right">
                          <Text strong>{formatNumber(summary.hoursSaved)}</Text>
                        </Table.Summary.Cell>
                      </Table.Summary.Row>
                    </Table.Summary>
                  );
                }}
              />
            )}
          </Card>

          <Row gutter={[16, 16]} style={{ marginTop: 16 }}>
            <Col xs={24} lg={14}>
              <Card className="elevate fade-in" size="small" title="Recent activity">
                {events.length === 0 ? (
                  <Empty description="No page views recorded in this window." />
                ) : (
                  <Table<AdoptionEvent>
                    size="small"
                    columns={eventColumns}
                    dataSource={events}
                    rowKey="id"
                    pagination={{
                      current: eventsPage,
                      pageSize: eventsPageSize,
                      total: eventsTotal,
                      showSizeChanger: false,
                      onChange: (page) => setEventsPage(page),
                    }}
                  />
                )}
              </Card>
            </Col>
            <Col xs={24} lg={10}>
              <Card className="elevate fade-in" size="small" title="Top pages">
                {pageBreakdown.length === 0 ? (
                  <Empty description="No page views recorded in this window." />
                ) : (
                  <Table<AdoptionPageBreakdown>
                    size="small"
                    columns={breakdownColumns}
                    dataSource={pageBreakdown}
                    rowKey={(row) => `${row.pageId}:${row.routePath || ""}`}
                    pagination={false}
                  />
                )}
              </Card>
            </Col>
          </Row>
        </>
      )}
    </div>
  );
}