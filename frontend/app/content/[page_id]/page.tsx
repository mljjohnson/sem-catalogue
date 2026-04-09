"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { useParams } from "next/navigation";
import axios from "axios";
import { Card, Typography, Tag, Table, Skeleton, Space } from "antd";
import { CONTENT_API_BASE } from "../../../src/lib/api_content";
import type { ContentPage, ListingDetail } from "../../../src/types_content";

type ContentExtract = {
  id: number;
  created_at: string;
  html_bytes: number;
  screenshot_bytes: number;
  listings: ListingDetail[];
};

type ContentPageResponse = {
  page: ContentPage;
  extracts: ContentExtract[];
  error?: string;
};

export default function ContentPageDetail() {
  const params = useParams<{ page_id: string }>();
  const pageId = params?.page_id as string;
  const [data, setData] = React.useState<ContentPageResponse | null>(null);
  const [loading, setLoading] = React.useState<boolean>(true);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    async function load() {
      try {
        const res = await axios.get<ContentPageResponse>(`${CONTENT_API_BASE}/pages/${pageId}`);
        if (res.data?.error) {
          setError(res.data.error);
        }
        setData(res.data);
      } catch (err: any) {
        setError(err.response?.data?.message || err.message || "Failed to load content page details");
      } finally {
        setLoading(false);
      }
    }
    if (pageId) load();
  }, [pageId]);

  const page = data?.page;
  const latestExtract = data?.extracts?.[0];
  const listings = latestExtract?.listings || page?.listings || [];
  const mainListings = listings.filter((l) => l.card_type !== "carousel_card");
  const carouselListings = listings.filter((l) => l.card_type === "carousel_card");
  const otherPromos = listings
    .filter((l) => l.has_promotion && !!l.promotion_text)
    .map((l, idx) => ({
      description: l.promotion_text || "",
      code: l.is_lto ? "LTO" : "",
      affiliate_link: l.button_link_url || l.name_link_url || l.image_link_url || "",
      item_id: l.item_id || "",
      _uniqueKey: `promo-${idx}-${l.brand_name || ""}-${l.product_name || ""}`,
    }));

  return (
    <div style={{ padding: "40px 24px 24px", maxWidth: 1200, margin: "0 auto" }}>
      <div style={{ marginBottom: 24 }}>
        <Typography.Title level={2} style={{ margin: 0 }}>
          Page Details — {page?.url ? (
            <Typography.Text type="secondary" style={{ fontWeight: 400, fontSize: 18 }}>
              <a href={page.url} target="_blank" rel="noreferrer">{page.url}</a>
            </Typography.Text>
          ) : null}
        </Typography.Title>
        <Space direction="vertical" size={0} style={{ marginTop: 8 }}>
          {page?.last_seen && (
            <Typography.Text type="secondary" style={{ fontSize: 14 }}>
              Last seen: {new Date(page.last_seen).toLocaleDateString()}
            </Typography.Text>
          )}
        </Space>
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
            {page?.url && (
              <Typography.Paragraph type="secondary">
                URL: <a href={page.url} target="_blank" rel="noreferrer">{page.url}</a>
              </Typography.Paragraph>
            )}
            {page?.catalogued !== undefined && (
              <Typography.Paragraph type="secondary">
                Catalogued: {page.catalogued === 1 ? "Yes" : "No"} | Page Status: {page.page_status || "Unknown"}
              </Typography.Paragraph>
            )}
            <Typography.Paragraph>
              This page needs to be processed through the content cataloguer to view its details.
            </Typography.Paragraph>
          </div>
        </Card>
      ) : (
        <>
          <Card className="elevate fade-in" title={`Listings (${mainListings.length})`} style={{ marginBottom: 16 }}>
            <Table<ListingDetail>
              rowKey={(r) => `${r.id}-${r.extract_id}`}
                dataSource={mainListings}
                pagination={false}
                size="small"
                tableLayout="fixed"
                scroll={{ x: true }}
                columns={[
                  {
                    title: "Position",
                    dataIndex: "position",
                    key: "position",
                    width: 90,
                    align: "center",
                    render: (v: number | null, r: ListingDetail) =>
                      r.card_type === "fpo" || r.card_type === "credit_card_fpo" ? "FPO" : v != null ? `P${v}` : "—",
                  },
                  {
                    title: "Type",
                    dataIndex: "card_type",
                    key: "card_type",
                    width: 130,
                    render: (v: ListingDetail["card_type"]) => {
                      if (v === "fpo" || v === "credit_card_fpo") return <Tag color="purple">FPO</Tag>;
                      if (v === "llm_template_card") return <Tag color="cyan">LLM Template</Tag>;
                      return <Tag color="blue">Product Card</Tag>;
                    },
                  },
                  { title: "Brand", dataIndex: "brand_name", key: "brand_name", width: 140, render: (v: string | null) => v || "—" },
                  { title: "Product", dataIndex: "product_name", key: "product_name", width: 220, render: (v: string | null, r: ListingDetail) => (
                    <Space direction="vertical" size={0}>
                      <span>{v || "—"}</span>
                      {r.item_id && (
                        <Typography.Text type="secondary" code copyable style={{ fontSize: 12 }}>
                          Product ID: {r.item_id}
                        </Typography.Text>
                      )}
                    </Space>
                  )},
                  {
                    title: "Superlative",
                    dataIndex: "superlative",
                    key: "superlative",
                    width: 220,
                    render: (v: string | null) => v || "—",
                  },
                  {
                    title: "Rating",
                    dataIndex: "star_rating",
                    key: "star_rating",
                    width: 90,
                    align: "center",
                    render: (v: string | null) => (v ? `⭐ ${v}` : "—"),
                  },
                  {
                    title: "CTA",
                    dataIndex: "cta_text",
                    key: "cta_text",
                    width: 120,
                    render: (v: string | null, r: ListingDetail) =>
                      r.has_cta ? (v || "—") : <Typography.Text type="secondary">No CTA</Typography.Text>,
                  },
                  {
                    title: "Image link",
                    dataIndex: "image_link_url",
                    key: "image_link_url",
                    width: 280,
                    render: (v: string | null) =>
                      v ? (
                        <a href={v} target="_blank" rel="noreferrer">
                          Open image link
                        </a>
                      ) : (
                        "—"
                      ),
                  },
                  {
                    title: "Button Link",
                    dataIndex: "button_link_url",
                    key: "button_link_url",
                    width: 280,
                    render: (v: string | null) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all" }}>{v}</a> : "—"),
                  },
                  {
                    title: "Promo",
                    dataIndex: "has_promotion",
                    key: "has_promotion",
                    width: 150,
                    render: (v: boolean, r: ListingDetail) =>
                      v ? <Tag color={r.is_lto ? "orange" : "purple"}>{r.is_lto ? "LTO" : "Promo"}</Tag> : "—",
                  },
                ]}
              />
          </Card>

          <Card className="elevate fade-in" title={`Carousel listings (${carouselListings.length})`} style={{ marginBottom: 16 }}>
            <Table<ListingDetail>
              rowKey={(r) => `carousel-${r.id}-${r.extract_id}`}
              dataSource={carouselListings}
              pagination={false}
              size="small"
              tableLayout="fixed"
              scroll={{ x: true }}
              columns={[
                {
                  title: "Carousel Pos",
                  dataIndex: "position",
                  key: "position",
                  width: 110,
                  align: "center",
                  render: (v: number | null) => (v != null ? `C${v}` : "—"),
                },
                { title: "Brand", dataIndex: "brand_name", key: "brand_name", width: 160, render: (v: string | null) => v || "—" },
                {
                  title: "Product",
                  dataIndex: "product_name",
                  key: "product_name",
                  width: 260,
                  render: (v: string | null, r: ListingDetail) => (
                    <Space direction="vertical" size={0}>
                      <span>{v || "—"}</span>
                      {r.item_id ? (
                        <Typography.Text type="secondary" code copyable style={{ fontSize: 12 }}>
                          Product ID: {r.item_id}
                        </Typography.Text>
                      ) : (
                        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                          Product ID: —
                        </Typography.Text>
                      )}
                    </Space>
                  ),
                },
                {
                  title: "Image link",
                  dataIndex: "image_link_url",
                  key: "image_link_url",
                  width: 280,
                  render: (v: string | null) =>
                    v ? (
                      <a href={v} target="_blank" rel="noreferrer">
                        Open image link
                      </a>
                    ) : (
                      "—"
                    ),
                },
                {
                  title: "Button Link",
                  dataIndex: "button_link_url",
                  key: "button_link_url",
                  width: 300,
                  render: (v: string | null) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all" }}>{v}</a> : "—"),
                },
              ]}
            />
          </Card>

          <Card className="elevate fade-in" title={`Other promotions (${otherPromos.length})`} style={{ marginBottom: 16 }}>
            <Table
              rowKey={(r: any) => r._uniqueKey}
              dataSource={otherPromos}
              pagination={false}
              size="small"
              tableLayout="fixed"
              scroll={{ x: true }}
              columns={[
                {
                  title: "Description",
                  dataIndex: "description",
                  key: "description",
                  render: (v: string, r: any) => (
                    <Space direction="vertical" size={0}>
                      {v ? <span>{v}</span> : null}
                      {r.item_id ? (
                        <Typography.Text type="secondary" code copyable style={{ fontSize: 12 }}>
                          Product ID: {r.item_id}
                        </Typography.Text>
                      ) : null}
                    </Space>
                  ),
                },
                { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
              ]}
            />
          </Card>
        </>
      )}
    </div>
  );
}

