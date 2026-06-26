"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import {
  Table, Tag, Input, Select, Button, Space, Typography, Segmented,
  Pagination, Divider, Tooltip, Card, ConfigProvider, Modal, List, Checkbox, Popover,
} from "antd";
import {
  CopyOutlined, ExportOutlined, SearchOutlined, LinkOutlined,
} from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import Link from "next/link";
import { useQuery, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fetchContentPages, fetchContentFacets, buildContentExportCsvUrl } from "../../src/lib/api_content";
import { formatListingPositionText, isCarouselSection } from "../../src/lib/content_listing";
import type { ContentPage, ListingSummary, ContentFilters } from "../../src/types_content";

const { Text, Paragraph } = Typography;

// Module-level singleton with staleTime so navigating away and back doesn't refetch
const queryClient = new QueryClient({
  defaultOptions: { queries: { staleTime: 5 * 60 * 1000 } },
});

// ── Promo tags ────────────────────────────────────────────────────────────────

const LTO_STYLE = { background: "#fff7e6", borderColor: "#ffa940", color: "#d46b08", fontSize: 11 };
const PROMO_STYLE = { background: "#f9f0ff", borderColor: "#d3adf7", color: "#531dab", fontSize: 11 };

function PromoTag({ isLto, text }: { isLto: boolean; text?: string | null }) {
  const tag = <Tag style={isLto ? LTO_STYLE : PROMO_STYLE}>{isLto ? "LTO" : "Promo"}</Tag>;
  return text ? <Tooltip title={text}>{tag}</Tooltip> : tag;
}

// ── Affiliate link cell ───────────────────────────────────────────────────────

function AffiliateLink({
  url,
  label,
}: {
  url: string | null | undefined;
  /** Short label in the cell; full URL shown in tooltip on hover */
  label: string;
}) {
  if (!url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
  return (
    <Tooltip title={<span style={{ wordBreak: "break-all", display: "block", maxWidth: 480 }}>{url}</span>}>
      <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#1677ff", whiteSpace: "nowrap" }}>
        <LinkOutlined style={{ marginRight: 4 }} />
        {label}
      </a>
    </Tooltip>
  );
}

// ── Listings table (used inside modal) ───────────────────────────────────────

function NofollowBadge({ nofollow, type }: { nofollow: boolean | null; type: string | null }) {
  if (type === "internal" && nofollow) {
    return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ff4d4f", color: "#a8071a" }}>⚠ internal has nofollow</Tag>;
  }
  if (type !== "external") return null;
  if (!nofollow) return <Tag style={{ fontSize: 10, marginLeft: 3, background: "#fff1f0", borderColor: "#ffa39e", color: "#cf1322" }}>⚠ no nofollow</Tag>;
  return null;
}

function ListingsTable({ listings }: { listings: ListingSummary[] }) {
  if (!listings.length) {
    return <Text type="secondary" style={{ padding: "8px 0", display: "block" }}>No listings extracted.</Text>;
  }

  const cols: ColumnsType<ListingSummary> = [
    {
      title: "Pos",
      dataIndex: "position",
      width: 120,
      render: (_: number | null, r: ListingSummary) => {
        const text = formatListingPositionText(r);
        const fpoInCarousel =
          isCarouselSection(r) && (r.card_type === "fpo" || r.card_type === "credit_card_fpo");
        return (
          <span style={{ fontSize: 11 }}>
            <span style={{ fontWeight: r.card_type === "fpo" || r.card_type === "credit_card_fpo" ? 600 : 400, color: fpoInCarousel ? "#722ed1" : undefined }}>
              {text}
            </span>
            {fpoInCarousel ? (
              <Tag color="purple" style={{ marginLeft: 6, fontSize: 10, lineHeight: "16px" }}>Carousel FPO</Tag>
            ) : null}
          </span>
        );
      },
    },
    {
      title: "Brand",
      dataIndex: "brand_name",
      width: 130,
      render: (v: string | null) => <span style={{ fontWeight: 500, fontSize: 12 }}>{v || "—"}</span>,
    },
    {
      title: "Product",
      dataIndex: "product_name",
      width: 180,
      render: (v: string | null) => (
        <span style={{ fontSize: 12, color: "#1677ff", fontWeight: 500 }}>{v || "—"}</span>
      ),
    },
    {
      title: "Product ID",
      dataIndex: "item_id",
      width: 130,
      render: (v: string | null) =>
        v ? (
          <Text copyable style={{ fontSize: 11, fontFamily: "monospace" }}>{v}</Text>
        ) : (
          <Text type="secondary" style={{ fontSize: 11 }}>—</Text>
        ),
    },
    {
      title: "Superlative",
      dataIndex: "superlative",
      width: 190,
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 11, color: "#595959" }}>{v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "Rating",
      dataIndex: "star_rating",
      width: 65,
      align: "center" as const,
      render: (v: string | null) =>
        v ? <span style={{ fontSize: 12 }}>⭐ {v}</span>
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
    {
      title: "CTA",
      width: 110,
      render: (_: unknown, r: ListingSummary) =>
        r.has_cta
          ? <span style={{ fontSize: 11, fontWeight: 500 }}>{r.cta_text || "—"}</span>
          : <Text type="secondary" style={{ fontSize: 11, fontStyle: "italic" }}>No CTA</Text>,
    },
    {
      title: "Image Link",
      width: 200,
      render: (_: unknown, r: ListingSummary) => (
        <div>
          <AffiliateLink url={r.image_link_url} label="Open image link" />
          <NofollowBadge nofollow={r.image_link_nofollow} type={r.image_link_type} />
        </div>
      ),
    },
    {
      title: "Button Link",
      width: 200,
      render: (_: unknown, r: ListingSummary) => (
        <div>
          <AffiliateLink url={r.button_link_url} label="Open button link" />
          <NofollowBadge nofollow={r.button_link_nofollow} type={r.button_link_type} />
        </div>
      ),
    },
    {
      title: "Promo",
      dataIndex: "has_promotion",
      width: 200,
      render: (v: boolean, r: ListingSummary) =>
        v ? <PromoTag isLto={r.is_lto} text={r.promotion_text} />
          : <Text type="secondary" style={{ fontSize: 11 }}>—</Text>,
    },
  ];

  return (
    <Table
      dataSource={listings}
      columns={cols}
      rowKey="id"
      size="small"
      pagination={false}
      scroll={{ x: "max-content" }}
    />
  );
}

const ACTIVE_WIDGET_TYPES = new Set<string>(["product_card", "cta_builder", "fpo", "credit_card_fpo"]);

const WIDGET_SECTION_CONFIG: { key: ListingSummary["card_type"]; title: string }[] = [
  { key: "product_card", title: "Product" },
  { key: "cta_builder", title: "CTA Builder" },
  { key: "fpo", title: "FPO" },
  { key: "credit_card_fpo", title: "Credit Card FPO" },
];

function SplitListingsByWidget({ listings }: { listings: ListingSummary[] }) {
  if (!listings.length) {
    return <Text type="secondary" style={{ padding: "8px 0", display: "block" }}>No listings extracted.</Text>;
  }

  const sorted = [...listings].sort((a, b) => {
    const ra = a.carousel_rail_index ?? 1;
    const rb = b.carousel_rail_index ?? 1;
    if (ra !== rb) return ra - rb;
    return (a.position ?? 0) - (b.position ?? 0);
  });

  const nonEmptySections = WIDGET_SECTION_CONFIG.map((section) => ({
    section,
    listings: sorted.filter((listing) => listing.card_type === section.key),
  })).filter((s) => s.listings.length > 0);

  const legacy = sorted.filter((l) => l.card_type == null || !ACTIVE_WIDGET_TYPES.has(l.card_type));

  return (
    <Space direction="vertical" size={12} style={{ width: "100%" }}>
      {nonEmptySections.map(({ section, listings: sectionListings }) => {
        return (
          <Card
            key={section.key}
            size="small"
            type="inner"
            title={`${section.title} (${sectionListings.length})`}
          >
            <ListingsTable listings={sectionListings} />
          </Card>
        );
      })}
      {legacy.length > 0 ? (
        <Card size="small" type="inner" title={`Other / legacy (${legacy.length})`}>
          <ListingsTable listings={legacy} />
        </Card>
      ) : null}
    </Space>
  );
}

/** Modal table: promo / LTO rows only — position, product, type, full promo copy */
function PromoListingsTable({ listings }: { listings: ListingSummary[] }) {
  if (!listings.length) {
    return (
      <Text type="secondary" style={{ padding: "8px 0", display: "block" }}>
        No card-level promotions in the latest extract. The page may still have site-wide or editorial promos
        (see “Other promotions” on the detail page).
      </Text>
    );
  }

  const cols: ColumnsType<ListingSummary> = [
    {
      title: "Pos",
      width: 120,
      render: (_: unknown, r: ListingSummary) => (
        <span style={{ fontSize: 11 }}>{formatListingPositionText(r)}</span>
      ),
    },
    {
      title: "Brand",
      dataIndex: "brand_name",
      width: 130,
      render: (v: string | null) => <span style={{ fontWeight: 500, fontSize: 12 }}>{v || "—"}</span>,
    },
    {
      title: "Product",
      dataIndex: "product_name",
      width: 160,
      render: (v: string | null) => <span style={{ fontSize: 12 }}>{v || "—"}</span>,
    },
    {
      title: "Product ID",
      dataIndex: "item_id",
      width: 120,
      render: (v: string | null) =>
        v ? (
          <Text copyable style={{ fontSize: 11, fontFamily: "monospace" }}>{v}</Text>
        ) : (
          <Text type="secondary" style={{ fontSize: 11 }}>—</Text>
        ),
    },
    {
      title: "Type",
      width: 88,
      align: "center" as const,
      render: (_: unknown, r: ListingSummary) =>
        r.is_lto ? <Tag style={LTO_STYLE}>LTO</Tag> : <Tag style={PROMO_STYLE}>Promo</Tag>,
    },
    {
      title: "Promotion text",
      dataIndex: "promotion_text",
      ellipsis: true,
      render: (v: string | null) =>
        v ? (
          <span style={{ fontSize: 12, whiteSpace: "normal" }}>{v}</span>
        ) : (
          <Text type="secondary" style={{ fontSize: 11 }}>—</Text>
        ),
    },
  ];

  return (
    <Table
      dataSource={listings}
      columns={cols}
      rowKey="id"
      size="small"
      pagination={false}
      scroll={{ x: "max-content" }}
    />
  );
}

// ── Main dashboard ─────────────────────────────────────────────────────────────

type ListModal = {
  open: boolean;
  title: string;
  items?: string[];
  listings?: ListingSummary[];
  /** 'promo' = compact promo/LTO table; default = full listings table */
  variant?: "listings" | "promo";
};

const COMPONENT_OPTIONS: { value: string; label: string }[] = [
  { value: "has_fpo", label: "FPO" },
  { value: "has_credit_card_fpo", label: "Credit Card FPO" },
  { value: "has_product_card", label: "Product Card" },
  { value: "has_cta_builder", label: "CTA Builder" },
];

function ComponentFilterDropdown({
  value,
  onChange,
}: {
  value: string[];
  onChange: (next: string[]) => void;
}) {
  const [open, setOpen] = React.useState(false);
  const total = COMPONENT_OPTIONS.length;
  const checked = value.length;
  const excluded = total - checked;

  const triggerLabel = excluded === 0
    ? "Components: all"
    : `Components: excluding ${excluded}`;
  const isActive = excluded > 0;

  const popoverContent = (
    <div style={{ minWidth: 200 }}>
      <div style={{ fontSize: 11, color: "#64748b", marginBottom: 8 }}>
        Untick a component to hide pages that contain it.
      </div>
      <Checkbox.Group
        value={value}
        onChange={(v) => onChange(v as string[])}
        style={{ display: "flex", flexDirection: "column", gap: 6 }}
      >
        {COMPONENT_OPTIONS.map((opt) => (
          <Checkbox key={opt.value} value={opt.value}>
            {opt.label}
          </Checkbox>
        ))}
      </Checkbox.Group>
      <Divider style={{ margin: "10px 0" }} />
      <Space size={6} style={{ width: "100%", justifyContent: "space-between" }}>
        <Button
          size="small"
          type="link"
          style={{ padding: 0 }}
          onClick={() => onChange(COMPONENT_OPTIONS.map((o) => o.value))}
        >
          Tick all
        </Button>
        <Button
          size="small"
          type="link"
          style={{ padding: 0 }}
          onClick={() => onChange([])}
        >
          Untick all
        </Button>
      </Space>
    </div>
  );

  return (
    <Popover
      content={popoverContent}
      trigger="click"
      open={open}
      onOpenChange={setOpen}
      placement="bottomLeft"
    >
      <Button
        style={{
          width: "100%",
          textAlign: "left",
          borderColor: isActive ? "#6366f1" : undefined,
          color: isActive ? "#4338ca" : undefined,
        }}
      >
        {triggerLabel}
      </Button>
    </Popover>
  );
}


function ContentDashboard() {
  const [filters, setFilters] = React.useState<ContentFilters>({
    limit: 50,
    offset: 0,
    region: "us",
    component_filters: ["has_fpo", "has_credit_card_fpo", "has_product_card", "has_cta_builder"],
  });
  const [listModal, setListModal] = React.useState<ListModal>({ open: false, title: "" });

  const { data, isFetching } = useQuery({
    queryKey: ["content-pages", filters],
    queryFn: () => fetchContentPages(filters),
    placeholderData: (prev) => prev,
  });
  const { data: facetsData } = useQuery({
    queryKey: ["content-facets"],
    queryFn: fetchContentFacets,
    staleTime: 5 * 60 * 1000,
  });

  const setFilter = (key: keyof ContentFilters, value: ContentFilters[keyof ContentFilters]) => {
    setFilters((f) => ({ ...f, [key]: value === "" ? undefined : value, offset: 0 }));
  };

  const pages: ContentPage[] = data?.pages ?? [];
  const total = data?.total ?? 0;
  const brandOptions = (facetsData?.brands ?? []).map((b) => ({ label: b, value: b }));
  const categoryOptions = (facetsData?.primary_categories ?? []).map((c) => ({ label: c, value: c }));
  const verticalOptions = (facetsData?.verticals ?? []).map((v) => ({ label: v, value: v }));

  const openModal = (modal: Omit<ListModal, "open">) =>
    setListModal({ open: true, ...modal });
  const closeModal = () => setListModal({ open: false, title: "", variant: undefined });

  const getFpoListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => l.card_type === "fpo" || l.card_type === "credit_card_fpo");

  const getProductListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => Boolean(l.product_name));
  
  const getPromoListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => l.has_promotion && !l.is_lto);
  
  const getLtoListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => l.is_lto);

  const columns: ColumnsType<ContentPage> = [
    {
      title: "URL",
      dataIndex: "url",
      width: 460,
      render: (v: string, r: ContentPage) => {
        let display = v;
        try {
          const u = new URL(v);
          display = (u.pathname || "/") + (u.search || "");
        } catch {}
        return (
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <div style={{ marginBottom: 0, flex: 1, minWidth: 0 }}>
              <a
                href={v}
                target="_blank"
                rel="noreferrer"
                title={v}
                style={{
                  whiteSpace: "normal",
                  wordBreak: "break-all",
                  display: "block",
                  lineHeight: 1.35,
                }}
              >
                {display}
              </a>
            </div>
            {r.airtable_id && (
              <Tooltip title="In Airtable">
                <div style={{ width: 6, height: 6, borderRadius: "50%", backgroundColor: "#22c55e", flexShrink: 0 }} />
              </Tooltip>
            )}
          </div>
        );
      },
    },
    {
      title: "Category",
      dataIndex: "primary_category",
      width: 140,
      align: "center",
      render: (v: string) => <span style={{ fontSize: 11 }}>{v || "—"}</span>,
    },
    {
      title: "Vertical",
      dataIndex: "vertical",
      width: 110,
      align: "center",
      render: (v: string) => <span style={{ fontSize: 11 }}>{v || "—"}</span>,
    },
    {
      title: "Brands",
      width: 80,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const brands = [...new Set(
          r.listings.map((l) => l.brand_name).filter(Boolean)
        )] as string[];
        if (!brands.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Brands", items: brands })}
          >
            {brands.length}
          </Button>
        );
      },
    },
    {
      title: "FPOs",
      width: 72,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const fpoListings = getFpoListings(r);
        if (!fpoListings.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "FPO", listings: fpoListings })}
          >
            {fpoListings.length}
          </Button>
        );
      },
    },
    {
      title: "Products",
      width: 82,
      align: "center",
      render: (_: number, r: ContentPage) => {
        const productListings = getProductListings(r);
        if (!productListings.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Products", listings: productListings })}
          >
            {productListings.length}
          </Button>
        );
      },
    },
    {
      title: "Product IDs",
      width: 90,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const productIds = [...new Set(
          r.listings.map((l) => l.item_id).filter(Boolean)
        )] as string[];
        if (!productIds.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Product IDs", items: productIds })}
          >
            {productIds.length}
          </Button>
        );
      },
    },
    {
      title: "Promo",
      width: 72,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const promoListings = getPromoListings(r);
        if (!promoListings.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small"
            type="primary"
            ghost
            shape="round"
            onClick={() => openModal({ title: "Promotions", listings: promoListings, variant: "promo" })}
          >
            {promoListings.length}
          </Button>
        );
      },
    },
    {
      title: "LTO",
      width: 72,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const ltoListings = getLtoListings(r);
        if (!ltoListings.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small"
            type="primary"
            ghost
            shape="round"
            onClick={() => openModal({ title: "LTO", listings: ltoListings, variant: "promo" })}
          >
            {ltoListings.length}
          </Button>
        );
      },
    },
    {
      title: "",
      key: "view",
      width: 80,
      align: "center",
      render: (_: unknown, r: ContentPage) => (
        <Link href={`/content-v1/${encodeURIComponent(r.page_id)}`} target="_blank">
          <Button size="small" type="primary" ghost shape="round">View</Button>
        </Link>
      ),
    },
  ];

  const onCopyUrls = async () => {
    const urls = pages.map((p) => p.url).join("\n");
    await navigator.clipboard.writeText(urls);
  };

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
      <div style={{ padding: "60px 24px 24px", maxWidth: 1600, margin: "0 auto" }}>

        {/* Hero */}
        <div className="hero">
          <div className="icon-container">
            <img src="/catalogue/landing-icon.svg" alt="Content icon" />
          </div>
          <Typography.Title level={2} style={{ margin: 0 }}>Content Catalogue</Typography.Title>
          <Typography.Text type="secondary">
            Forbes Advisor content pages — FPOs, product cards, link compliance
          </Typography.Text>
        </div>

        {isFetching && <div className="loading-bar" />}

        {/* Filters */}
        <Card title="Advanced Filters" size="small" className="elevate fade-in" style={{ marginBottom: 12 }}>
          <div className="filters-grid">

            {/* Row 1: searches + segmented filters */}
            <div className="filters-row-1">
              <div style={{ gridColumn: "span 2" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by URL…"
                  onSearch={(v) => setFilter("search", v || undefined)}
                  enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <div style={{ gridColumn: "span 2" }}>
                <Select
                  showSearch
                  allowClear
                  placeholder="Brands…"
                  optionFilterProp="label"
                  options={brandOptions}
                  value={filters.brand_name ?? undefined}
                  onChange={(v) => setFilter("brand_name", v || undefined)}
                  style={{ width: "100%" }}
                />
              </div>
              <Space
                align="center"
                size={10}
                style={{ gridColumn: "span 2", flexWrap: "nowrap", whiteSpace: "nowrap" }}
              >
                <Tooltip
                  title={(
                    <div style={{ fontSize: 11, lineHeight: 1.5 }}>
                      Filters pages by whether any extracted listing has a promotion badge/copy.
                      <br />
                      <b>Yes</b>: has at least one non-LTO promotion.
                      <br />
                      <b>No</b>: has no non-LTO promotions.
                    </div>
                  )}
                >
                  <Typography.Text
                    type="secondary"
                    style={{
                      fontSize: 12,
                      whiteSpace: "nowrap",
                      minWidth: 44,
                      borderBottom: "1px dotted #94a3b8",
                      cursor: "help",
                    }}
                  >
                    Promo
                  </Typography.Text>
                </Tooltip>
                <Segmented
                  className="segmented-gradient"
                  options={[
                    { label: "All", value: "all" },
                    { label: "Yes", value: "yes" },
                    { label: "No", value: "no" },
                  ]}
                  value={
                    filters.has_promotions === undefined || filters.has_promotions === null
                      ? "all"
                      : filters.has_promotions ? "yes" : "no"
                  }
                  onChange={(v) => {
                    const map: Record<string, boolean | undefined> = { all: undefined, yes: true, no: false };
                    setFilter("has_promotions", map[v as string]);
                  }}
                />
              </Space>
              <Space
                align="center"
                size={10}
                style={{ gridColumn: "span 2", flexWrap: "nowrap", whiteSpace: "nowrap" }}
              >
                <Tooltip
                  title={(
                    <div style={{ fontSize: 11, lineHeight: 1.5 }}>
                      Filters pages by card-level Limited Time Offer flags.
                      <br />
                      <b>Yes</b>: has at least one listing marked as LTO.
                      <br />
                      <b>No</b>: has no listings marked as LTO.
                    </div>
                  )}
                >
                  <Typography.Text
                    type="secondary"
                    style={{
                      fontSize: 12,
                      whiteSpace: "nowrap",
                      minWidth: 36,
                      borderBottom: "1px dotted #94a3b8",
                      cursor: "help",
                    }}
                  >
                    LTO
                  </Typography.Text>
                </Tooltip>
                <Segmented
                  className="segmented-gradient"
                  options={[
                    { label: "All", value: "all" },
                    { label: "Yes", value: "yes" },
                    { label: "No", value: "no" },
                  ]}
                  value={
                    filters.has_lto === undefined || filters.has_lto === null
                      ? "all"
                      : filters.has_lto ? "yes" : "no"
                  }
                  onChange={(v) => {
                    const map: Record<string, boolean | undefined> = { all: undefined, yes: true, no: false };
                    setFilter("has_lto", map[v as string]);
                  }}
                />
              </Space>
              <Space
                align="center"
                size={10}
                style={{ gridColumn: "span 2", flexWrap: "nowrap", whiteSpace: "nowrap" }}
              >
                <Typography.Text
                  type="secondary"
                  style={{ fontSize: 12, whiteSpace: "nowrap", minWidth: 88 }}
                  title="Best Listing V2"
                >
                  LLM template
                </Typography.Text>
                <Segmented
                  className="segmented-gradient"
                  options={[
                    { label: "All", value: "all" },
                    { label: "Yes", value: "yes" },
                    { label: "No", value: "no" },
                  ]}
                  value={
                    filters.is_llm_template === undefined || filters.is_llm_template === null
                      ? "all"
                      : filters.is_llm_template ? "yes" : "no"
                  }
                  onChange={(v) => {
                    const map: Record<string, boolean | undefined> = { all: undefined, yes: true, no: false };
                    setFilter("is_llm_template", map[v as string]);
                  }}
                />
              </Space>
              <div style={{ gridColumn: "span 2" }}>
                <ComponentFilterDropdown
                  value={filters.component_filters ?? []}
                  onChange={(v) => setFilter("component_filters", v)}
                />
              </div>
            </div>

            {/* Row 2: category / vertical dropdowns + actions */}
            <div className="filters-row-2">
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  mode="multiple"
                  showSearch
                  allowClear
                  placeholder="Categories…"
                  optionFilterProp="label"
                  style={{ width: "100%" }}
                  options={categoryOptions}
                  value={
                    Array.isArray(filters.primary_category)
                      ? filters.primary_category
                      : filters.primary_category
                        ? [filters.primary_category]
                        : undefined
                  }
                  onChange={(v) => setFilter("primary_category", v)}
                />
              </div>
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  showSearch allowClear placeholder="Verticals…"
                  optionFilterProp="label"
                  style={{ width: "100%" }}
                  options={verticalOptions}
                  value={filters.vertical ?? undefined}
                  onChange={(v) => setFilter("vertical", v)}
                />
              </div>
              <div style={{ gridColumn: "span 2" }}>
                <Select
                  placeholder="Country/Region…"
                  style={{ width: "100%" }}
                  value={filters.region ?? "us"}
                  onChange={(v) => setFilter("region", (v as ContentFilters["region"]) || "us")}
                  options={[
                    { label: "US (default)", value: "us" },
                    { label: "UK", value: "uk" },
                    { label: "Canada", value: "ca" },
                    { label: "Australia", value: "au" },
                    { label: "All regions", value: "all" },
                  ]}
                />
              </div>
              <div style={{ gridColumn: "span 2" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by Product ID…"
                  onSearch={(v) => setFilter("product_id", v || undefined)}
                  enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <Space size={8} style={{ gridColumn: "span 2", justifySelf: "end" }}>
                <Button onClick={onCopyUrls} icon={<CopyOutlined />} size="small">
                  Copy URLs
                </Button>
                <a href={buildContentExportCsvUrl(filters)} target="_blank" rel="noreferrer">
                  <Button type="primary" className="gradient-btn" icon={<ExportOutlined />} size="small">
                    Export CSV
                  </Button>
                </a>
              </Space>
            </div>
          </div>

          <div style={{ marginTop: 12, color: "#888", fontSize: 13 }}>
            Showing {(filters.offset || 0) + 1}–{Math.min((filters.offset || 0) + (filters.limit || 50), total)} of {total} pages
          </div>
        </Card>

        <Card size="small" className="elevate fade-in">
          <Table<ContentPage>
            rowKey="page_id"
            columns={columns}
            dataSource={pages}
            loading={isFetching}
            pagination={false}
            size="small"
            bordered
            sticky
            scroll={{ x: 1180 }}
          />
          <Divider style={{ margin: "12px 0" }} />
          <Pagination
            current={(filters.offset || 0) / (filters.limit || 50) + 1}
            pageSize={filters.limit}
            total={total}
            showSizeChanger
            pageSizeOptions={[25, 50, 100, 200] as unknown as number[]}
            onChange={(page, pageSize) =>
              setFilters((f) => ({ ...f, offset: (page - 1) * pageSize, limit: pageSize }))
            }
          />
        </Card>

        {/* Shared modal for brand list / listings detail */}
        <Modal
          open={listModal.open}
          title={listModal.title}
          width={listModal.listings ? (listModal.variant === "promo" ? 920 : 1320) : 400}
          onCancel={closeModal}
          footer={<Button onClick={closeModal}>Close</Button>}
        >
          {listModal.listings ? (
            listModal.variant === "promo" ? (
              <PromoListingsTable listings={listModal.listings} />
            ) : (
              <SplitListingsByWidget listings={listModal.listings} />
            )
          ) : (
            listModal.items && (
              <List
                size="small"
                dataSource={listModal.items}
                renderItem={(it) => <List.Item style={{ padding: "6px 0" }}>{it}</List.Item>}
                locale={{ emptyText: "No items" }}
              />
            )
          )}
        </Modal>
      </div>
    </ConfigProvider>
  );
}

export default function ContentPage() {
  return (
    <QueryClientProvider client={queryClient}>
      <ContentDashboard />
    </QueryClientProvider>
  );
}
