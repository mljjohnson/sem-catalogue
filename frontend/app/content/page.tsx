"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import {
  Table, Tag, Input, Select, Button, Space, Typography, Segmented,
  Pagination, Divider, Tooltip, Card, ConfigProvider, Modal, List,
} from "antd";
import {
  CopyOutlined, ExportOutlined, SearchOutlined, LinkOutlined,
} from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import Link from "next/link";
import { useQuery, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fetchContentPages, buildContentExportCsvUrl } from "../../src/lib/api_content";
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

function AffiliateLink({ url }: { url: string | null | undefined; nofollow?: boolean | null }) {
  if (!url) return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
  return (
    <a href={url} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#1677ff", wordBreak: "break-all" }}>
      <LinkOutlined style={{ marginRight: 4 }} />{url}
    </a>
  );
}

// ── Listings table (used inside modal) ───────────────────────────────────────

function NofollowBadge({ nofollow, type }: { nofollow: boolean | null; type: string | null }) {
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
      width: 200,
      render: (v: string | null, r: ListingSummary) => (
        <div>
          <div style={{ fontSize: 12, color: "#1677ff", fontWeight: 500 }}>{v || "—"}</div>
          {r.item_id && (
            <Tag style={{ marginTop: 3, fontSize: 10, fontFamily: "monospace", background: "#f5f5f5", borderColor: "#d9d9d9", color: "#595959" }}>
              {r.item_id}
            </Tag>
          )}
        </div>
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
      width: 280,
      render: (_: unknown, r: ListingSummary) => (
        <div>
          <AffiliateLink url={r.image_link_url} nofollow={r.image_link_type === "external" ? r.image_link_nofollow : null} />
          <NofollowBadge nofollow={r.image_link_nofollow} type={r.image_link_type} />
        </div>
      ),
    },
    {
      title: "Button Link",
      width: 280,
      render: (_: unknown, r: ListingSummary) => (
        <div>
          <AffiliateLink url={r.button_link_url} nofollow={r.button_link_type === "external" ? r.button_link_nofollow : null} />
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

// ── Main dashboard ─────────────────────────────────────────────────────────────

type ListModal = { open: boolean; title: string; items?: string[]; listings?: ListingSummary[] };

function ContentDashboard() {
  const [filters, setFilters] = React.useState<ContentFilters>({ limit: 50, offset: 0 });
  const [listModal, setListModal] = React.useState<ListModal>({ open: false, title: "" });

  const { data, isFetching } = useQuery({
    queryKey: ["content-pages", filters],
    queryFn: () => fetchContentPages(filters),
    placeholderData: (prev) => prev,
  });

  const setFilter = (key: keyof ContentFilters, value: ContentFilters[keyof ContentFilters]) => {
    setFilters((f) => ({ ...f, [key]: value === "" ? undefined : value, offset: 0 }));
  };

  const pages: ContentPage[] = data?.pages ?? [];
  const total = data?.total ?? 0;

  const openModal = (modal: Omit<ListModal, "open">) =>
    setListModal({ open: true, ...modal });
  const closeModal = () => setListModal({ open: false, title: "" });

  const getFpoListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => l.card_type === "fpo" || l.card_type === "credit_card_fpo");

  const getProductListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => l.card_type === "product_card" && !isCarouselSection(l));

  const getCarouselListings = (page: ContentPage): ListingSummary[] =>
    page.listings.filter((l) => isCarouselSection(l));

  const columns: ColumnsType<ContentPage> = [
    {
      title: "URL",
      dataIndex: "url",
      width: 320,
      render: (v: string, r: ContentPage) => {
        let display = v;
        try {
          const u = new URL(v);
          display = (u.pathname || "/") + (u.search || "");
        } catch {}
        return (
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <Paragraph
              ellipsis={{ rows: 1 }}
              style={{ marginBottom: 0, flex: 1 }}
              title={v}
            >
              <a href={v} target="_blank" rel="noreferrer">{display}</a>
            </Paragraph>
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
          r.listings.filter((l) => !isCarouselSection(l)).map((l) => l.brand_name).filter(Boolean)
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
      dataIndex: "fpo_count",
      width: 72,
      align: "center",
      render: (v: number, r: ContentPage) => {
        if (!v) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        const fpoListings = getFpoListings(r);
        const fpoPartners = [
          ...new Set(
            fpoListings
              .map((l) => l.brand_name)
              .filter(Boolean)
          ),
        ] as string[];
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "FPO", items: fpoPartners, listings: fpoListings })}
          >
            {v}
          </Button>
        );
      },
    },
    {
      title: "Products",
      dataIndex: "product_card_count",
      width: 82,
      align: "center",
      render: (v: number, r: ContentPage) => {
        if (!v) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        const productListings = getProductListings(r);
        const productNames = [
          ...new Set(
            productListings
              .map((l) => l.product_name)
              .filter(Boolean)
          ),
        ] as string[];
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Main list products", items: productNames, listings: productListings })}
          >
            {v}
          </Button>
        );
      },
    },
    {
      title: "Carousel",
      dataIndex: "carousel_card_count",
      width: 78,
      align: "center",
      render: (_: number, r: ContentPage) => {
        const n = r.carousel_card_count ?? 0;
        if (!n) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        const carouselListings = getCarouselListings(r).filter((l) => l.card_type === "carousel_card");
        const names = [...new Set(carouselListings.map((l) => l.product_name).filter(Boolean))] as string[];
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Carousel cards", items: names, listings: carouselListings })}
          >
            {n}
          </Button>
        );
      },
    },
    {
      title: "Item IDs",
      width: 90,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const itemIds = [...new Set(
          r.listings.filter((l) => !isCarouselSection(l)).map((l) => l.item_id).filter(Boolean)
        )] as string[];
        if (!itemIds.length) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button
            size="small" type="primary" ghost shape="round"
            onClick={() => openModal({ title: "Item IDs", items: itemIds })}
          >
            {itemIds.length}
          </Button>
        );
      },
    },
    {
      title: "Promo",
      width: 70,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        if (!r.has_promotions) return null;
        const hasLto = r.listings.some((l) => l.is_lto);
        return <PromoTag isLto={hasLto} />;
      },
    },
    {
      title: "Page Status",
      dataIndex: "page_status",
      width: 110,
      align: "center",
      render: (_: unknown, r: ContentPage) => {
        const s = r.page_status || "Active";
        return <Tag color={s === "Active" ? "green" : "orange"}>{s}</Tag>;
      },
    },
    {
      title: "",
      key: "view",
      width: 80,
      align: "center",
      render: (_: unknown, r: ContentPage) => (
        <Link href={`/content/${encodeURIComponent(r.page_id)}`} target="_blank">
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
              <div style={{ gridColumn: "span 3" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by URL…"
                  onSearch={(v) => setFilter("search", v || undefined)}
                  enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <div style={{ gridColumn: "span 3" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by brand…"
                  onSearch={(v) => setFilter("brand_name", v || undefined)}
                  enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <Space
                align="center" size={6}
                style={{ gridColumn: "span 2", flexWrap: "nowrap", whiteSpace: "nowrap" }}
              >
                <Typography.Text type="secondary" style={{ fontSize: 12, whiteSpace: "nowrap" }}>Promo</Typography.Text>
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
              <div style={{ gridColumn: "span 4" }}>
                <Select
                  allowClear
                  placeholder="Widget type…"
                  style={{ width: "100%" }}
                  value={filters.card_type ?? undefined}
                  onChange={(v) => setFilter("card_type", v)}
                >
                  <Select.Option value="">All</Select.Option>
                  <Select.Option value="fpo">FPO</Select.Option>
                  <Select.Option value="credit_card_fpo">Credit Card FPO</Select.Option>
                  <Select.Option value="product_card">Product Card</Select.Option>
                  <Select.Option value="carousel_card">Carousel</Select.Option>
                </Select>
              </div>
            </div>

            {/* Row 2: category / vertical dropdowns + actions */}
            <div className="filters-row-2">
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  showSearch allowClear placeholder="Categories…"
                  optionFilterProp="label"
                  style={{ width: "100%" }}
                  onChange={(v) => setFilter("primary_category", v)}
                >
                  {[
                    "Personal Checking", "Personal Savings", "CDs", "Credit Cards",
                    "Personal Loans", "Mortgage", "Insurance", "Investing",
                    "Budgeting", "Debt Relief", "Travel Insurance",
                  ].map((c) => (
                    <Select.Option key={c} value={c}>{c}</Select.Option>
                  ))}
                </Select>
              </div>
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  showSearch allowClear placeholder="Verticals…"
                  optionFilterProp="label"
                  style={{ width: "100%" }}
                  onChange={(v) => setFilter("vertical", v)}
                >
                  {[
                    "Banking", "Credit Cards", "Insurance", "Investing",
                    "Loans", "Mortgages", "Personal Finance", "Health",
                  ].map((v) => (
                    <Select.Option key={v} value={v}>{v}</Select.Option>
                  ))}
                </Select>
              </div>
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  allowClear
                  placeholder="Page type…"
                  style={{ width: "100%" }}
                  value={
                    filters.is_llm_template === true
                      ? "true"
                      : filters.is_llm_template === false
                        ? "false"
                        : undefined
                  }
                  onChange={(v) => {
                    if (v === "" || v === undefined) setFilter("is_llm_template", undefined);
                    else setFilter("is_llm_template", v === "true");
                  }}
                >
                  <Select.Option value="">All</Select.Option>
                  <Select.Option value="true">LLM template (Best Listing V2)</Select.Option>
                  <Select.Option value="false">Standard</Select.Option>
                </Select>
              </div>
              <div style={{ gridColumn: "span 1" }} />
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
            scroll={{ x: 1220 }}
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
          width={listModal.listings ? 920 : 400}
          onCancel={closeModal}
          footer={<Button onClick={closeModal}>Close</Button>}
        >
          {listModal.items && (
            <List
              size="small"
              dataSource={listModal.items}
              renderItem={(it) => <List.Item style={{ padding: "6px 0" }}>{it}</List.Item>}
              locale={{ emptyText: "No items" }}
            />
          )}
          {listModal.listings && <ListingsTable listings={listModal.listings} />}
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
