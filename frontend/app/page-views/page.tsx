"use client";

import React, { useState, useEffect } from "react";
import "@ant-design/v5-patch-for-react-19";
import axios from "axios";
import { Card, Typography, Table, Input, Button, Space, Tag, Select, Statistic, Row, Col } from "antd";
import { EyeOutlined, ReloadOutlined, SearchOutlined, UserOutlined } from "@ant-design/icons";
import { useRouter } from "next/navigation";

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

const { Title, Text } = Typography;
const { Search } = Input;

interface PageView {
  id: number;
  page_id: string;
  page_url: string;
  user_email: string | null;
  user_name: string | null;
  viewed_at: string | null;
  ip_address: string | null;
}

interface AllPageViewsResponse {
  views: PageView[];
  total: number;
  limit: number;
  offset: number;
}

export default function PageViewsTracking() {
  const router = useRouter();
  const [data, setData] = useState<AllPageViewsResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [pageIdFilter, setPageIdFilter] = useState<string>("");
  const [userEmailFilter, setUserEmailFilter] = useState<string>("");
  const [pagination, setPagination] = useState({ current: 1, pageSize: 50 });

  const loadPageViews = async (page: number = 1, pageSize: number = 50) => {
    setLoading(true);
    try {
      const params: any = {
        limit: pageSize,
        offset: (page - 1) * pageSize,
      };
      
      if (pageIdFilter.trim()) {
        params.page_id = pageIdFilter.trim();
      }
      
      if (userEmailFilter.trim()) {
        params.user_email = userEmailFilter.trim();
      }
      
      const res = await axios.get<AllPageViewsResponse>(`${API_BASE}/ai/page-views/all`, { params });
      setData(res.data);
      setPagination({ current: page, pageSize });
    } catch (err: any) {
      console.error("Failed to load page views:", err);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadPageViews(pagination.current, pagination.pageSize);
  }, []);

  const handleSearch = () => {
    setPagination({ current: 1, pageSize: pagination.pageSize });
    loadPageViews(1, pagination.pageSize);
  };

  const handleReset = () => {
    setPageIdFilter("");
    setUserEmailFilter("");
    setPagination({ current: 1, pageSize: pagination.pageSize });
    setTimeout(() => {
      loadPageViews(1, pagination.pageSize);
    }, 0);
  };

  const handleTableChange = (page: number, pageSize: number) => {
    setPagination({ current: page, pageSize });
    loadPageViews(page, pageSize);
  };

  // Get unique users count
  const uniqueUsers = data?.views
    ? new Set(data.views.filter(v => v.user_email).map(v => v.user_email)).size
    : 0;

  // Get unique pages count
  const uniquePages = data?.views
    ? new Set(data.views.map(v => v.page_id)).size
    : 0;

  const columns = [
    {
      title: "Page URL",
      dataIndex: "page_url",
      key: "page_url",
      width: 350,
      render: (url: string, record: PageView) => {
        const isDashboard = record.page_id === "dashboard";
        const isSpecialPage = isDashboard;
        
        return (
          <Space direction="vertical" size={0}>
            {isSpecialPage ? (
              <Text strong style={{ wordBreak: "break-all", whiteSpace: "normal" }}>
                {url || "Unknown"}
              </Text>
            ) : (
              <a
                href={`/page/${record.page_id}`}
                onClick={(e) => {
                  e.preventDefault();
                  router.push(`/page/${record.page_id}`);
                }}
                style={{ wordBreak: "break-all", whiteSpace: "normal" }}
              >
                {url || "Unknown"}
              </a>
            )}
            <Text type="secondary" style={{ fontSize: 11 }}>
              ID: {record.page_id}
            </Text>
          </Space>
        );
      },
    },
    {
      title: "User Name",
      dataIndex: "user_name",
      key: "user_name",
      width: 180,
      render: (v: string | null) =>
        v ? (
          <Typography.Text strong>{v}</Typography.Text>
        ) : (
          <Typography.Text type="secondary" style={{ fontStyle: "italic" }}>
            Unknown
          </Typography.Text>
        ),
    },
    {
      title: "Email",
      dataIndex: "user_email",
      key: "user_email",
      width: 220,
      render: (v: string | null) =>
        v ? (
          <Typography.Text copyable>{v}</Typography.Text>
        ) : (
          <Typography.Text type="secondary" style={{ fontStyle: "italic" }}>
            Not available
          </Typography.Text>
        ),
    },
    {
      title: "Viewed At",
      dataIndex: "viewed_at",
      key: "viewed_at",
      width: 180,
      sorter: (a: PageView, b: PageView) => {
        if (!a.viewed_at || !b.viewed_at) return 0;
        return new Date(a.viewed_at).getTime() - new Date(b.viewed_at).getTime();
      },
      render: (v: string | null) =>
        v ? (
          <Typography.Text>{new Date(v).toLocaleString()}</Typography.Text>
        ) : (
          <Typography.Text type="secondary">-</Typography.Text>
        ),
    },
    {
      title: "IP Address",
      dataIndex: "ip_address",
      key: "ip_address",
      width: 140,
      render: (v: string | null) =>
        v ? (
          <Typography.Text code style={{ fontSize: 12 }}>
            {v}
          </Typography.Text>
        ) : (
          <Typography.Text type="secondary">-</Typography.Text>
        ),
    },
  ];

  return (
    <div style={{ padding: "40px 24px 24px", maxWidth: 1400, margin: "0 auto" }}>
      <Space direction="vertical" size={24} style={{ width: "100%" }}>
        <div>
          <Title level={3} style={{ marginBottom: 8 }}>
            <EyeOutlined /> Page Views Tracking
          </Title>
          <Text type="secondary">Track all page views across the system</Text>
        </div>

        {/* Statistics */}
        {data && (
          <Row gutter={16}>
            <Col span={6}>
              <Card>
                <Statistic
                  title="Total Views"
                  value={data.total}
                  prefix={<EyeOutlined />}
                />
              </Card>
            </Col>
            <Col span={6}>
              <Card>
                <Statistic
                  title="Unique Users"
                  value={uniqueUsers}
                  prefix={<UserOutlined />}
                />
              </Card>
            </Col>
            <Col span={6}>
              <Card>
                <Statistic title="Unique Pages" value={uniquePages} />
              </Card>
            </Col>
            <Col span={6}>
              <Card>
                <Statistic
                  title="Showing"
                  value={data.views.length}
                  suffix={`/ ${data.total}`}
                />
              </Card>
            </Col>
          </Row>
        )}

        {/* Filters */}
        <Card size="small" bodyStyle={{ padding: 16 }}>
          <Space direction="vertical" size={12} style={{ width: "100%" }}>
            <Space wrap style={{ width: "100%" }}>
              <Search
                placeholder="Filter by Page ID"
                value={pageIdFilter}
                onChange={(e) => setPageIdFilter(e.target.value)}
                onSearch={handleSearch}
                style={{ width: 300 }}
                allowClear
              />
              <Search
                placeholder="Filter by User Email"
                value={userEmailFilter}
                onChange={(e) => setUserEmailFilter(e.target.value)}
                onSearch={handleSearch}
                style={{ width: 300 }}
                allowClear
              />
              <Button type="primary" icon={<SearchOutlined />} onClick={handleSearch}>
                Search
              </Button>
              <Button icon={<ReloadOutlined />} onClick={handleReset}>
                Reset
              </Button>
              <Button
                icon={<ReloadOutlined />}
                onClick={() => loadPageViews(pagination.current, pagination.pageSize)}
                loading={loading}
              >
                Refresh
              </Button>
            </Space>
          </Space>
        </Card>

        {/* Table */}
        <Card>
          <Table
            rowKey={(r: PageView) => r.id.toString()}
            dataSource={data?.views || []}
            columns={columns}
            loading={loading}
            pagination={{
              current: pagination.current,
              pageSize: pagination.pageSize,
              total: data?.total || 0,
              showSizeChanger: true,
              showTotal: (total) => `Total ${total} views`,
              pageSizeOptions: ["25", "50", "100", "200"],
            }}
            onChange={(paginationConfig) => {
              if (paginationConfig.current && paginationConfig.pageSize) {
                handleTableChange(paginationConfig.current, paginationConfig.pageSize);
              }
            }}
            size="small"
            scroll={{ x: 1200 }}
          />
        </Card>
      </Space>
    </div>
  );
}

