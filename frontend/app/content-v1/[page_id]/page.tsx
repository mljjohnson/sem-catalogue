"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { useParams } from "next/navigation";
import axios from "axios";
import { Card, Typography, Tag, Table, Skeleton, Space, Tooltip } from "antd";
import { ExportOutlined } from "@ant-design/icons";
import { getContentApiBase } from "../../../src/lib/api_content";
import { formatListingPositionText } from "../../../src/lib/content_listing";
import type { ContentPage, ListingDetail, StandalonePromotion } from "../../../src/types_content";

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
  standalone_promotions?: StandalonePromotion[];
  error?: string;
};

function AffiliateUrlCell({ url, label }: { url: string | null | undefined; label: string }) {
  if (!url) return <>—</>;
  return (
    <Tooltip title={<span style={{ wordBreak: "break-all", display: "block", maxWidth: 480 }}>{url}</span>}>
      <a href={url} target="_blank" rel="noreferrer" style={{ whiteSpace: "nowrap" }}>
        {label}
      </a>
    </Tooltip>
  );
}

function getLinkLabel(linkType: "internal" | "external" | "none" | null, fallback: string): string {
  if (linkType === "external") return "External link";
  if (linkType === "internal") return "Internal link";
  return fallback;
}

function NofollowStatusTag({
  linkType,
  nofollow,
}: {
  linkType: "internal" | "external" | "none" | null;
  nofollow: boolean | null;
}) {
  if (linkType === "internal" && nofollow) {
    return (
      <Tag color="red" style={{ marginInlineEnd: 0, borderRadius: 999, fontWeight: 500 }}>
        Issue: Internal link has nofollow
      </Tag>
    );
  }
  if (linkType === "external" && nofollow !== true) {
    return (
      <Tag color="volcano" style={{ marginInlineEnd: 0, borderRadius: 999, fontWeight: 500 }}>
        Issue: External link missing nofollow
      </Tag>
    );
  }
  return null;
}

function ListingPromoCell({ r }: { r: ListingDetail }) {
  if (!r.has_promotion) return <>—</>;
  const promoTooltip = r.is_lto
    ? "LTO: limited-time offer detected on this listing."
    : "Promo: non-LTO promotion detected on this listing.";
  return (
    <Space direction="vertical" size={2} style={{ maxWidth: 280 }}>
      <Tooltip title={promoTooltip}>
        <Tag color={r.is_lto ? "orange" : "purple"}>{r.is_lto ? "LTO" : "Promo"}</Tag>
      </Tooltip>
      {r.promotion_text ? (
        <Typography.Text style={{ fontSize: 12, whiteSpace: "normal" }}>{r.promotion_text}</Typography.Text>
      ) : null}
    </Space>
  );
}

export default function ContentPageDetail() {
  const params = useParams<{ page_id: string }>();
  const pageId = params?.page_id as string;
  const [data, setData] = React.useState<ContentPageResponse | null>(null);
  const [loading, setLoading] = React.useState<boolean>(true);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    async function load() {
      try {
        const res = await axios.get<ContentPageResponse>(`${getContentApiBase()}/pages/${pageId}`);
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
  const sortedListings = [...listings].sort((a, b) => {
    const ra = a.carousel_rail_index ?? 1;
    const rb = b.carousel_rail_index ?? 1;
    if (ra !== rb) return ra - rb;
    return (a.position ?? 0) - (b.position ?? 0);
  });
  const ACTIVE_WIDGET_TYPES = new Set<string>(["product_card", "cta_builder", "fpo", "credit_card_fpo"]);
  const sectionConfigs: { key: ListingDetail["card_type"]; title: string }[] = [
    { key: "product_card", title: "Product" },
    { key: "cta_builder", title: "CTA Builder" },
    { key: "fpo", title: "FPO" },
    { key: "credit_card_fpo", title: "Credit Card FPO" },
  ];
  const nonEmptySections = sectionConfigs
    .map((section) => ({
      section,
      listings: sortedListings.filter((l) => l.card_type === section.key),
    }))
    .filter((s) => s.listings.length > 0);
  const legacyListings = sortedListings.filter(
    (l) => l.card_type == null || !ACTIVE_WIDGET_TYPES.has(l.card_type),
  );
  const standalonePromos = (data?.standalone_promotions ?? []).map((p, idx) => ({
    ...p,
    _uniqueKey: `standalone-${idx}-${p.description || ""}-${p.code || ""}`,
  }));

  const listingColumns = [
    {
      title: "Position",
      dataIndex: "position",
      key: "position",
      width: 120,
      align: "center" as const,
      render: (_v: number | null, r: ListingDetail) => formatListingPositionText(r),
    },
    { title: "Network", dataIndex: "network", key: "network", width: 130, render: (v: string | null) => v || "—" },
    { title: "Brand", dataIndex: "brand_name", key: "brand_name", width: 140, render: (v: string | null) => v || "—" },
    { title: "Product", dataIndex: "product_name", key: "product_name", width: 180, render: (v: string | null) => v || "—" },
    {
      title: "Product ID",
      dataIndex: "item_id",
      key: "item_id",
      width: 130,
      render: (v: string | null) =>
        v ? (
          <Typography.Text copyable style={{ fontSize: 12, fontFamily: "monospace" }}>{v}</Typography.Text>
        ) : (
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>—</Typography.Text>
        ),
    },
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
      align: "center" as const,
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
      width: 200,
      render: (v: string | null) => <AffiliateUrlCell url={v} label="Open image link" />,
    },
    {
      title: "Button Link",
      dataIndex: "button_link_url",
      key: "button_link_url",
      width: 200,
      render: (_v: string | null, r: ListingDetail) => (
        <Space direction="vertical" size={4}>
          <AffiliateUrlCell
            url={r.button_link_url}
            label={getLinkLabel(r.button_link_type, "Button link")}
          />
          <NofollowStatusTag linkType={r.button_link_type} nofollow={r.button_link_nofollow} />
        </Space>
      ),
    },
    {
      title: (
        <Tooltip
          title={
            <div style={{ fontSize: 11, lineHeight: 1.5 }}>
              <b>Promo</b>: listing has a non-LTO promotion.
              <br />
              <b>LTO</b>: listing has a limited-time offer.
            </div>
          }
        >
          <span style={{ borderBottom: "1px dotted #94a3b8", cursor: "help" }}>Promo</span>
        </Tooltip>
      ),
      dataIndex: "has_promotion",
      key: "has_promotion",
      width: 280,
      render: (_v: boolean, r: ListingDetail) => <ListingPromoCell r={r} />,
    },
  ];

  const downloadDetailCsv = React.useCallback(() => {
    if (!page) return;

    const headers = [
      "row_type",
      "page_id",
      "url",
      "vertical",
      "primary_category",
      "is_llm_template",
      "last_seen",
      "audited_verified_at",
      "listing_section",
      "carousel_rail_index",
      "listing_position",
      "card_type",
      "is_monetised",
      "network",
      "brand_name",
      "product_name",
      "product_id",
      "superlative",
      "star_rating",
      "has_cta",
      "cta_text",
      "image_link_url",
      "image_link_type",
      "image_link_nofollow",
      "button_link_url",
      "button_link_type",
      "button_link_nofollow",
      "name_link_url",
      "name_link_type",
      "name_link_nofollow",
      "has_promotion",
      "is_lto",
      "promotion_text",
      "standalone_description",
      "standalone_code",
      "standalone_affiliate_link",
    ];

    const escapeCsv = (value: unknown): string => {
      const str = value === null || value === undefined ? "" : String(value);
      if (/[",\n]/.test(str)) return `"${str.replace(/"/g, "\"\"")}"`;
      return str;
    };

    const rows: string[][] = [];
    for (const listing of listings) {
      rows.push([
        "listing",
        page.page_id,
        page.url || "",
        page.vertical || "",
        page.primary_category || "",
        page.is_llm_template ? "true" : "false",
        page.last_seen || "",
        page.audited_verified_at || "",
        listing.listing_section || "main",
        listing.carousel_rail_index ?? "",
        listing.position ?? "",
        listing.card_type || "",
        listing.is_monetised ? "true" : "false",
        listing.network || "",
        listing.brand_name || "",
        listing.product_name || "",
        listing.item_id || "",
        listing.superlative || "",
        listing.star_rating || "",
        listing.has_cta ? "true" : "false",
        listing.cta_text || "",
        listing.image_link_url || "",
        listing.image_link_type || "",
        listing.image_link_nofollow === null ? "" : (listing.image_link_nofollow ? "true" : "false"),
        listing.button_link_url || "",
        listing.button_link_type || "",
        listing.button_link_nofollow === null ? "" : (listing.button_link_nofollow ? "true" : "false"),
        listing.name_link_url || "",
        listing.name_link_type || "",
        listing.name_link_nofollow === null ? "" : (listing.name_link_nofollow ? "true" : "false"),
        listing.has_promotion ? "true" : "false",
        listing.is_lto ? "true" : "false",
        listing.promotion_text || "",
        "",
        "",
        "",
      ]);
    }

    for (const promo of standalonePromos) {
      rows.push([
        "standalone_promotion",
        page.page_id,
        page.url || "",
        page.vertical || "",
        page.primary_category || "",
        page.is_llm_template ? "true" : "false",
        page.last_seen || "",
        page.audited_verified_at || "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        promo.item_id || "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        promo.description || "",
        promo.code || "",
        promo.affiliate_link || "",
      ]);
    }

    const csvContent = [headers, ...rows]
      .map((row) => row.map(escapeCsv).join(","))
      .join("\n");
    const blob = new Blob(["\uFEFF", csvContent], { type: "text/csv;charset=utf-8;" });
    const dlUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = dlUrl;
    a.download = `content_page_detail_${page.page_id}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(dlUrl);
  }, [page, listings, standalonePromos]);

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
          <Space size={8} align="center" wrap>
            {page?.last_seen && (
              <Typography.Text type="secondary" style={{ fontSize: 14 }}>
                Last seen: {new Date(page.last_seen).toLocaleDateString()}
              </Typography.Text>
            )}
          </Space>
          {page?.audited_verified_at && (
            <Typography.Text type="secondary" style={{ fontSize: 14 }}>
              Audited & Verified:{" "}
              {new Date(page.audited_verified_at).toLocaleString(undefined, {
                dateStyle: "medium",
                timeStyle: "short",
              })}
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
          <Card
            className="elevate fade-in"
            title={(
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                <span>{`Listings (${listings.length})`}</span>
                <Space size={10} align="center">
                  {page &&
                    (page.is_llm_template ? (
                      <Tag color="geekblue" style={{ marginInlineEnd: 0 }}>LLM Template</Tag>
                    ) : (
                      <Tag style={{ marginInlineEnd: 0 }}>Standard Template</Tag>
                    ))}
                  <a
                    href="#"
                    onClick={(e) => {
                      e.preventDefault();
                      downloadDetailCsv();
                    }}
                    style={{ fontSize: 13, fontWeight: 500 }}
                  >
                    <ExportOutlined style={{ marginRight: 6 }} />
                    Export CSV
                  </a>
                </Space>
              </div>
            )}
            style={{ marginBottom: 16 }}
          >
            <Space direction="vertical" size={16} style={{ width: "100%" }}>
              {nonEmptySections.length === 0 && legacyListings.length === 0 ? (
                <Typography.Text type="secondary">No listings found for this page.</Typography.Text>
              ) : null}
              {nonEmptySections.map(({ section, listings: sectionListings }) => {
                return (
                  <Card
                    key={section.key}
                    className="elevate fade-in"
                    type="inner"
                    title={`${section.title} (${sectionListings.length})`}
                  >
                    <Table<ListingDetail>
                      rowKey={(r) => `${section.key}-${r.id}-${r.extract_id}`}
                      dataSource={sectionListings}
                      pagination={false}
                      size="small"
                      tableLayout="fixed"
                      scroll={{ x: true }}
                      columns={listingColumns}
                    />
                  </Card>
                );
              })}
              {legacyListings.length > 0 ? (
                <Card
                  className="elevate fade-in"
                  type="inner"
                  title={`Other / legacy (${legacyListings.length})`}
                >
                  <Table<ListingDetail>
                    rowKey={(r) => `legacy-${r.id}-${r.extract_id}`}
                    dataSource={legacyListings}
                    pagination={false}
                    size="small"
                    tableLayout="fixed"
                    scroll={{ x: true }}
                    columns={listingColumns}
                  />
                </Card>
              ) : null}
            </Space>
          </Card>

          {standalonePromos.length > 0 ? (
          <Card
            className="elevate fade-in"
            title={`Other promotions — not on a product card (${standalonePromos.length})`}
            style={{ marginBottom: 16 }}
          >
            <Typography.Paragraph type="secondary" style={{ marginTop: 0, marginBottom: 12, fontSize: 13 }}>
              Page-level or editorial callouts from extraction (sticky bars, headers, etc.) — not duplicated on product rows above.
            </Typography.Paragraph>
            <Table
              rowKey={(r: StandalonePromotion & { _uniqueKey: string }) => r._uniqueKey}
              dataSource={standalonePromos}
              pagination={false}
              size="small"
              tableLayout="fixed"
              scroll={{ x: true }}
              columns={[
                {
                  title: "Description",
                  dataIndex: "description",
                  key: "description",
                  render: (v: string) => (v ? <span>{v}</span> : <Typography.Text type="secondary">—</Typography.Text>),
                },
                {
                  title: "Product ID",
                  dataIndex: "item_id",
                  key: "item_id",
                  width: 130,
                  render: (v: string | undefined) =>
                    v ? (
                      <Typography.Text copyable style={{ fontSize: 12, fontFamily: "monospace" }}>{v}</Typography.Text>
                    ) : (
                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>—</Typography.Text>
                    ),
                },
                { title: "Code", dataIndex: "code", key: "code", width: 120, render: (v: string) => (v ? <Tag color="blue">{v}</Tag> : <span />) },
                { title: "Affiliate link", dataIndex: "affiliate_link", key: "affiliate_link", width: 260, render: (v: string) => (v ? <a href={v} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>{v}</a> : <span />) },
              ]}
            />
          </Card>
          ) : null}
        </>
      )}
    </div>
  );
}

