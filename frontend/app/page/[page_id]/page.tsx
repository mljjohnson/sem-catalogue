"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { useParams } from "next/navigation";
import axios from "axios";
import { Card, Typography, Tag, Table, Skeleton, Button, Space } from "antd";
import { EyeOutlined, ReloadOutlined } from "@ant-design/icons";

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

interface PageView {
  id: number;
  user_email: string | null;
  user_name: string | null;
  viewed_at: string | null;
  ip_address: string | null;
}

interface PageViewsResponse {
  page_id: string;
  url: string;
  views: PageView[];
  total: number;
  limit: number;
  offset: number;
}

export default function PageDetail() {
  const params = useParams<{ page_id: string }>();
  const pageId = params?.page_id as string;
  const [data, setData] = React.useState<any>(null);
  const [loading, setLoading] = React.useState<boolean>(true);
  const [error, setError] = React.useState<string | null>(null);
  const [pageViews, setPageViews] = React.useState<PageViewsResponse | null>(null);
  const [viewsLoading, setViewsLoading] = React.useState<boolean>(false);
  const [showViews, setShowViews] = React.useState<boolean>(false);

  React.useEffect(() => {
    async function load() {
      try {
        const res = await axios.get(`${API_BASE}/ai/extracts/${pageId}`);
        if (res.data.error) {
          setError(res.data.message || res.data.error);
          setData(res.data); // Still set data for partial info
        } else {
          setData(res.data);
        }
      } catch (err: any) {
        setError(err.response?.data?.message || err.message || "Failed to load page data");
      } finally {
        setLoading(false);
      }
    }
    if (pageId) load();
  }, [pageId]);

  const loadPageViews = React.useCallback(async () => {
    if (!pageId) return;
    setViewsLoading(true);
    try {
      const res = await axios.get<PageViewsResponse>(`${API_BASE}/ai/extracts/${pageId}/views`);
      setPageViews(res.data);
    } catch (err: any) {
      console.error("Failed to load page views:", err);
    } finally {
      setViewsLoading(false);
    }
  }, [pageId]);

  React.useEffect(() => {
    if (showViews && !pageViews) {
      loadPageViews();
    }
  }, [showViews, pageViews, loadPageViews]);

  const listings = ((data?.data?.listings as any[]) || []).map((listing, idx) => ({
    ...listing,
    _uniqueKey: `listing-${idx}-${listing.brand_name || ''}-${listing.product_name || ''}`,
  }));
  const otherPromos = ((data?.data?.other_promotions as any[]) || []).map((promo, idx) => ({
    ...promo,
    _uniqueKey: `promo-${idx}-${promo.description || ''}-${promo.code || ''}`,
  }));

  return (
    <div style={{ padding: "40px 24px 24px", maxWidth: 1200, margin: "0 auto" }}>
      <div style={{ marginBottom: 24 }}>
        <Typography.Title level={2} style={{ margin: 0 }}>
          Page Details — {data?.url ? (
            <Typography.Text type="secondary" style={{ fontWeight: 400, fontSize: 18 }}>
              <a href={data.url} target="_blank" rel="noreferrer">{data.url}</a>
            </Typography.Text>
          ) : null}
        </Typography.Title>
        {data?.last_seen && (
          <Typography.Text type="secondary" style={{ fontSize: 14 }}>
            Last seen: {new Date(data.last_seen).toLocaleDateString()}
          </Typography.Text>
        )}
        <div className="title-accent" />
      </div>

      {loading ? (
        <Card className="elevate fade-in" style={{ marginBottom: 16 }}>
          <Skeleton active paragraph={{ rows: 6 }} />
        </Card>
      ) : error ? (
        <Card className="elevate fade-in" style={{ marginBottom: 16 }}>
          <div style={{ padding: "24px", textAlign: "center" }}>
            <Typography.Title level={4} type="warning">⚠️ {error}</Typography.Title>
            {data?.url && (
              <Typography.Paragraph type="secondary">
                URL: <a href={data.url} target="_blank" rel="noreferrer">{data.url}</a>
              </Typography.Paragraph>
            )}
            {data?.catalogued !== undefined && (
              <Typography.Paragraph type="secondary">
                Catalogued: {data.catalogued === 1 ? "Yes" : "No"} | Page Status: {data.page_status || "Unknown"}
              </Typography.Paragraph>
            )}
            <Typography.Paragraph>
              This page needs to be processed through the cataloguer to view its details.
            </Typography.Paragraph>
          </div>
        </Card>
      ) : !error && (
        <>
          {listings.length > 0 && (
            <Card className="elevate fade-in" title={`Listings (${listings.length})`} style={{ marginBottom: 16 }}>
              <Table
                rowKey={(r: any) => r._uniqueKey}
                dataSource={listings}
                pagination={false}
                size="small"
                tableLayout="fixed"
                scroll={{ x: true }}
                columns={[
                  { title: "Brand", dataIndex: "brand_name", key: "brand_name", width: 140 },
                  { title: "Product", dataIndex: "product_name", key: "product_name", width: 180, render: (v: string, r: any) => v || r.product_offer_name },
                  { title: "Description", dataIndex: "description", key: "description" },
                  { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                  { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
                  { title: "Position", dataIndex: "position", key: "position", width: 90, align: "center" },
                  { title: "Has promo", dataIndex: "has_promotion", key: "has_promotion", width: 110, align: "center", render: (v: boolean) => (v ? <Tag style={{ borderColor: "#22c55e", color: "#22c55e", background: "transparent" }}>Yes</Tag> : <Tag style={{ borderColor: "#9ca3af", color: "#6b7280", background: "transparent" }}>No</Tag>) },
                ]}
              />
            </Card>
          )}

          <Card className="elevate fade-in" title={`Other promotions (${otherPromos.length})`} style={{ marginBottom: 16 }}>
            <Table
              rowKey={(r: any) => r._uniqueKey}
              dataSource={otherPromos}
              pagination={false}
              size="small"
              tableLayout="fixed"
              scroll={{ x: true }}
              columns={[
                { title: "Description", dataIndex: "description", key: "description" },
                { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
              ]}
            />
          </Card>

          <Card 
            className="elevate fade-in" 
            title={
              <Space>
                <EyeOutlined />
                <span>Page Views Activity</span>
                {pageViews && (
                  <Typography.Text type="secondary" style={{ fontSize: 14, fontWeight: 400 }}>
                    ({pageViews.total} total)
                  </Typography.Text>
                )}
              </Space>
            }
            extra={
              <Space>
                {showViews && (
                  <Button
                    icon={<ReloadOutlined />}
                    size="small"
                    onClick={loadPageViews}
                    loading={viewsLoading}
                  >
                    Refresh
                  </Button>
                )}
                <Button
                  type={showViews ? "default" : "primary"}
                  icon={<EyeOutlined />}
                  size="small"
                  onClick={() => {
                    setShowViews(!showViews);
                    if (!showViews && !pageViews) {
                      loadPageViews();
                    }
                  }}
                >
                  {showViews ? "Hide" : "Show"} Views
                </Button>
              </Space>
            }
            style={{ marginBottom: 16 }}
          >
            {showViews ? (
              viewsLoading && !pageViews ? (
                <Skeleton active paragraph={{ rows: 5 }} />
              ) : pageViews && pageViews.views.length > 0 ? (
                <Table
                  rowKey={(r: PageView) => r.id.toString()}
                  dataSource={pageViews.views}
                  pagination={{
                    pageSize: 10,
                    showSizeChanger: true,
                    showTotal: (total) => `Total ${total} views`,
                  }}
                  size="small"
                  tableLayout="fixed"
                  scroll={{ x: true }}
                  columns={[
                    {
                      title: "User Name",
                      dataIndex: "user_name",
                      key: "user_name",
                      width: 200,
                      render: (v: string | null) => (
                        v ? (
                          <Typography.Text strong>{v}</Typography.Text>
                        ) : (
                          <Typography.Text type="secondary" style={{ fontStyle: "italic" }}>Unknown</Typography.Text>
                        )
                      ),
                    },
                    {
                      title: "Email",
                      dataIndex: "user_email",
                      key: "user_email",
                      width: 250,
                      render: (v: string | null) => (
                        v ? (
                          <Typography.Text copyable>{v}</Typography.Text>
                        ) : (
                          <Typography.Text type="secondary" style={{ fontStyle: "italic" }}>Not available</Typography.Text>
                        )
                      ),
                    },
                    {
                      title: "Viewed At",
                      dataIndex: "viewed_at",
                      key: "viewed_at",
                      width: 200,
                      render: (v: string | null) => (
                        v ? (
                          <Typography.Text>
                            {new Date(v).toLocaleString()}
                          </Typography.Text>
                        ) : (
                          <Typography.Text type="secondary">-</Typography.Text>
                        )
                      ),
                    },
                    {
                      title: "IP Address",
                      dataIndex: "ip_address",
                      key: "ip_address",
                      width: 150,
                      render: (v: string | null) => (
                        v ? (
                          <Typography.Text code style={{ fontSize: 12 }}>{v}</Typography.Text>
                        ) : (
                          <Typography.Text type="secondary">-</Typography.Text>
                        )
                      ),
                    },
                  ]}
                />
              ) : (
                <div style={{ padding: "24px", textAlign: "center" }}>
                  <Typography.Text type="secondary">No page views recorded yet.</Typography.Text>
                </div>
              )
            ) : (
              <div style={{ padding: "24px", textAlign: "center" }}>
                <Typography.Text type="secondary">
                  Click "Show Views" to see who has viewed this page.
                </Typography.Text>
              </div>
            )}
          </Card>
        </>
      )}
    </div>
  );
}


