"use client";

import React from "react";
import "@ant-design/v5-patch-for-react-19";
import { Table, Tag, Input, Select, Button, Space, Typography, Segmented, Pagination, Flex, Divider, Tooltip, Card, Row, Col, ConfigProvider, Modal, List } from "antd";
import Link from "next/link";
import { Resizable } from "react-resizable";
import { CopyOutlined, ExportOutlined, LinkOutlined, SearchOutlined, BarcodeOutlined } from "@ant-design/icons";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import Image from "next/image";

// Logo mapping for different domains
const DOMAIN_LOGOS: Record<string, string> = {
  "carshieldplans.com": "/sem-catalogue/logos/carshield-logo.png",
  "dollargeek.com": "/sem-catalogue/logos/dollargeek-logo.png", 
  "expertise.com": "/sem-catalogue/logos/expertise-logo.png",
  "forbes.com": "/sem-catalogue/logos/forbes-icon.png",
  "forbeshealth.com": "/sem-catalogue/logos/health-logo.png",
  "gorenewalbyandersen.com": "/sem-catalogue/logos/rewewal-by-andersen-logo.png",
  "usatoday.com": "/sem-catalogue/logos/usat-logo.png",
};

function getLogoForUrl(url: string): string | null {
  try {
    const parsedUrl = new URL(url);
    const hostname = parsedUrl.hostname.replace(/^www\./, ""); // Remove www prefix
    const pathname = parsedUrl.pathname;
    
    // Special case: Forbes Health - check for forbeshealth.com domain OR /health/ path
    if (hostname === "forbeshealth.com" || pathname.startsWith("/health/")) {
      return DOMAIN_LOGOS["forbeshealth.com"];
    }
    
    return DOMAIN_LOGOS[hostname] || null;
  } catch {
    return null;
  }
}

// build query string without qs dependency
function buildQuery(params: Record<string, any>): string {
  const usp = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v === undefined || v === null || v === "") return;
    if (Array.isArray(v)) {
      v.forEach((vv) => {
        if (vv !== undefined && vv !== null && vv !== "") usp.append(k, String(vv));
      });
    } else {
      usp.append(k, String(v));
    }
  });
  return usp.toString();
}

type PageItem = {
  id: number;
  page_id: string;
  url: string;
  canonical_url: string;
  status_code: number;
  primary_category: string | null;
  vertical: string | null;
  template_type: string | null;
  has_coupons: boolean;
  has_promotions?: boolean;
  brand_list: string[];
  brand_positions: string | null;
  product_list?: string[];
  product_positions?: string | null;
  last_seen?: string | null;
  page_status?: string | null;
  page_type?: "listing" | "single_product" | null;
  airtable_id?: string | null;
  sessions?: number | null;
  page_groups?: string[];
  item_ids?: string[];
};

type PagesResponse = {
  items: PageItem[];
  total: number;
  limit: number;
  offset: number;
};

type Filters = {
  search?: string;
  affiliate_search?: string;
  coupons?: boolean | null;
  promotions?: boolean | null;
  brands?: string[];
  products?: string[];
  primary_category?: string;
  vertical?: string;
  template_type?: string;
  publisher?: string;
  status?: number | null;
  page_status?: string;
  page_groups?: string[];
  limit?: number;
  offset?: number;
  sort?: string;
};

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

export default function HomePage() {
  const [filters, setFilters] = React.useState<Filters>({ limit: 50, offset: 0, status: 200, promotions: null, coupons: null, page_status: "Active" });
  const [data, setData] = React.useState<PagesResponse>({ items: [], total: 0, limit: 50, offset: 0 });
  const [loading, setLoading] = React.useState(false);
  const [facets, setFacets] = React.useState<{ brands: string[]; primary_categories: string[]; verticals: string[]; page_groups: Array<{name: string; count: number}> }>({ brands: [], primary_categories: [], verticals: [], page_groups: [] });
  const [listModal, setListModal] = React.useState<{ open: boolean; title: string; items: string[]; note?: string }>( { open: false, title: "", items: [] } );
  const [itemIdSearch, setItemIdSearch] = React.useState("");
  const [itemIdResults, setItemIdResults] = React.useState<{ product: any; pages: any[] } | null>(null);
  const [itemIdLoading, setItemIdLoading] = React.useState(false);

  const fetchPages = React.useCallback(async () => {
    setLoading(true);
    const query = buildQuery(
      {
        search: filters.search || undefined,
        affiliate_search: filters.affiliate_search || undefined,
        coupons: filters.coupons ?? undefined,
        promotions: filters.promotions ?? undefined,
        brands: filters.brands && filters.brands.length ? filters.brands : undefined,
        products: filters.products && filters.products.length ? filters.products : undefined,
        primary_category: filters.primary_category || undefined,
        vertical: filters.vertical || undefined,
        template_type: filters.template_type || undefined,
        publisher: filters.publisher || undefined,
        status: filters.status,
        page_status: filters.page_status === undefined ? "all" : filters.page_status,
        page_groups: filters.page_groups && filters.page_groups.length ? filters.page_groups : undefined,
        limit: filters.limit ?? 50,
        offset: filters.offset ?? 0,
        sort: filters.sort || "last_seen:desc",
      }
    );
    const res = await axios.get<PagesResponse>(`${API_BASE}/pages?${query}`);
    setData(res.data);
    setLoading(false);
  }, [filters]);

  React.useEffect(() => {
    fetchPages();
  }, [fetchPages]);

  const searchByItemId = React.useCallback(async () => {
    const id = (itemIdSearch || "").trim();
    if (!id) return;
    setItemIdLoading(true);
    setItemIdResults(null);
    try {
      const res = await axios.get(`${API_BASE}/products/pages-by-item-id`, { params: { item_id: id } });
      if (res.data?.error) {
        setItemIdResults({ product: { item_id: id, product_name: "", brand_name: "", affiliate_url: "" }, pages: [] });
      } else {
        setItemIdResults({ product: res.data.product || {}, pages: res.data.pages || [] });
      }
    } catch {
      setItemIdResults({ product: { item_id: id }, pages: [] });
    } finally {
      setItemIdLoading(false);
    }
  }, [itemIdSearch]);

  // Track dashboard view
  React.useEffect(() => {
    const trackDashboardView = async () => {
      try {
        await axios.post(`${API_BASE}/track/dashboard`, {}, {
          headers: {
            'Authorization': typeof window !== 'undefined' ? localStorage.getItem('auth_token') || '' : ''
          }
        });
      } catch (err) {
        // Silently fail - tracking is non-critical
        console.debug('Dashboard tracking failed:', err);
      }
    };
    trackDashboardView();
  }, []);

  // Load global facets so filters search across all rows, not just the current page
  React.useEffect(() => {
    (async () => {
      try {
        const [facetsRes, groupsRes] = await Promise.all([
          axios.get(`${API_BASE}/facets`),
          axios.get(`${API_BASE}/page-groups`)
        ]);
        setFacets({
          brands: facetsRes.data?.brands || [],
          primary_categories: facetsRes.data?.primary_categories || [],
          verticals: facetsRes.data?.verticals || [],
          page_groups: groupsRes.data?.page_groups || [],
        });
      } catch {
        // ignore facet load errors
      }
    })();
  }, []);

  const items = data.items || [];
  const total = data.total || 0;
  const brandOptions = (facets.brands || []).map((b) => ({ label: b, value: b }));
  const productOptions = Array.from(new Set(items.flatMap((i) => (i as any).product_list || []))).map((p) => ({ label: p, value: p }));
  
  // Build category-to-vertical mapping from actual data
  const categoryToVertical = React.useMemo(() => {
    const mapping: Record<string, string> = {};
    items.forEach((item) => {
      if (item.primary_category && item.vertical) {
        mapping[item.primary_category] = item.vertical;
      }
    });
    return mapping;
  }, [items]);
  
  // Filter categories by selected vertical
  const allCategoryOptions = (facets.primary_categories || []).map((c) => ({ label: c as string, value: c as string }));
  const categoryOptions = filters.vertical 
    ? allCategoryOptions.filter(opt => categoryToVertical[opt.value] === filters.vertical)
    : allCategoryOptions;
    
  const verticalOptions = (facets.verticals || []).map((v) => ({ label: v as string, value: v as string }));
  const pageGroupOptions = (facets.page_groups || []).map((g) => ({ label: `${g.name} (${g.count})`, value: g.name }));
  
  // Publisher options derived from URLs
  const publisherOptions = [
    { label: "Forbes", value: "forbes.com" },
    { label: "Forbes Health", value: "forbeshealth.com" },
    { label: "Expertise.com", value: "expertise.com" },
    { label: "DollarGeek", value: "dollargeek.com" },
  ];

  const baseColumns: ColumnsType<PageItem> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      sorter: true,
      width: 320,
      render: (v: string, r: PageItem) => {
        let display = v;
        try {
          const u = new URL(v);
          display = (u.pathname || "/") + (u.search || "");
        } catch {}
        
        const logoSrc = getLogoForUrl(v);
        
        return (
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            {logoSrc && (
              <div style={{
                width: 16,
                height: 16,
                borderRadius: 3,
                overflow: "hidden",
                flexShrink: 0
              }}>
                <Image
                  src={logoSrc}
                  alt="Site logo"
                  width={16}
                  height={16}
                  style={{ width: "100%", height: "100%", objectFit: "cover" }}
                />
              </div>
            )}
            <Typography.Paragraph ellipsis={{ rows: 1 }} style={{ marginBottom: 0, flex: 1 }} title={v}>
              <a href={v} target="_blank" rel="noreferrer">{display}</a>
            </Typography.Paragraph>
            {r.airtable_id && (
              <Tooltip title="In Airtable">
                <div style={{
                  width: 6,
                  height: 6,
                  borderRadius: "50%",
                  backgroundColor: "#22c55e",
                  flexShrink: 0
                }} />
              </Tooltip>
            )}
          </div>
        );
      },
    },
    { 
      title: "Category", 
      dataIndex: "primary_category", 
      key: "primary_category", 
      sorter: true, 
      width: 140, 
      align: "center",
      render: (text: string) => <span style={{ fontSize: 11 }}>{text}</span>
    },
    { 
      title: "Vertical", 
      dataIndex: "vertical", 
      key: "vertical", 
      sorter: true, 
      width: 120, 
      align: "center",
      render: (text: string) => <span style={{ fontSize: 11 }}>{text}</span>
    },
    {
      title: "Brands",
      dataIndex: "brand_list",
      key: "brand_list",
      width: 90,
      align: "center",
      render: (_: any, r: PageItem) => {
        const count = r.page_type === "single_product" ? 1 : (r.brand_list?.length || 0);
        const items = r.brand_list || [];
        return (
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({ open: true, title: "Brands", items, note: r.page_type === "single_product" ? "Single product page" : undefined })}>{count}</Button>
        );
      },
    },
    {
      title: "Products",
      dataIndex: "product_list",
      key: "product_list",
      width: 90,
      align: "center",
      render: (_: any, r: PageItem) => {
        const count = r.page_type === "single_product" ? 1 : ((r.product_list || []).length);
        const items = r.product_list || [];
        return (
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({ open: true, title: "Products", items, note: r.page_type === "single_product" ? "Single product page" : undefined })}>{count}</Button>
        );
      },
    },
    {
      title: "Item IDs",
      dataIndex: "item_ids",
      key: "item_ids",
      width: 100,
      align: "center",
      render: (_: any, r: PageItem) => {
        const ids = r.item_ids || [];
        if (ids.length === 0) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        return (
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({ open: true, title: "Item IDs", items: ids, note: "Product identifiers from this page" })}>{ids.length}</Button>
        );
      },
    },
    {
      title: "Sessions",
      dataIndex: "sessions",
      key: "sessions",
      sorter: true,
      width: 90,
      align: "center",
      render: (_: any, r: PageItem) => {
        const sessions = r.sessions ?? 0;
        return <span>{sessions.toLocaleString()}</span>;
      },
    },
    {
      title: "Page Groups",
      dataIndex: "page_groups",
      key: "page_groups",
      width: 140,
      align: "left",
      render: (_: any, r: PageItem) => {
        const groups = r.page_groups || [];
        if (groups.length === 0) return <span style={{ color: "#9ca3af", fontSize: 11 }}>—</span>;
        
        const truncate = (str: string, maxLen: number = 15) => {
          return str.length > maxLen ? str.substring(0, maxLen) + "…" : str;
        };
        
          if (groups.length === 1) {
            return (
              <Tooltip title={groups[0]}>
                <span style={{ 
                  fontSize: 11, 
                  padding: "2px 5px", 
                  background: "#f3f4f6", 
                  borderRadius: 3, 
                  color: "#374151",
                  display: "inline-block"
                }}>
                  {truncate(groups[0])}
                </span>
              </Tooltip>
            );
          }

          const remaining = groups.length - 1;
          return (
            <div style={{ display: "flex", alignItems: "center", gap: 4 }}>
              <Tooltip title={groups[0]}>
                <span style={{ 
                  fontSize: 11, 
                  padding: "2px 5px", 
                  background: "#f3f4f6", 
                  borderRadius: 3, 
                  color: "#374151",
                  display: "inline-block"
                }}>
                  {truncate(groups[0], 12)}
                </span>
              </Tooltip>
              <span
                style={{ 
                  padding: "2px 6px", 
                  fontSize: 11, 
                  background: "#e5e7eb",
                  borderRadius: 3,
                  color: "#374151",
                  cursor: "pointer",
                  display: "inline-block"
                }}
                onClick={() => setListModal({ open: true, title: "Page Groups", items: groups })}
              >
                +{remaining}
              </span>
            </div>
          );
      },
    },
    {
      title: "Page Status",
      dataIndex: "page_status",
      key: "page_status",
      sorter: true,
      width: 110,
      align: "center",
      render: (_: any, r: PageItem) => {
        const status = r.page_status || "Active";
        return (
          <Tag color={status === "Active" ? "green" : "orange"}>
            {status}
          </Tag>
        );
      },
    },
    {
      title: "",
      key: "view",
      width: 90,
      align: "center",
      render: (_: any, r: PageItem) => (
        <Link href={`/page/${r.page_id}`} target="_blank">
          <Button size="small" type="primary" ghost shape="round">View</Button>
        </Link>
      ),
    },
  ];

  // Resizable columns wiring
  const ResizableTitle = (props: any) => {
    const { onResize, width, children, ...restProps } = props;
    if (!width) {
      return <th {...restProps}>{children}</th>;
    }
    return (
      <Resizable
        width={width}
        height={0}
        handle={<span style={{ position: "absolute", right: 0, top: 0, bottom: 0, width: 8, cursor: "col-resize" }} />}
        onResize={onResize}
        draggableOpts={{ enableUserSelectHack: false }}
      >
        <th {...restProps}>{children}</th>
      </Resizable>
    );
  };

  const [columns, setColumns] = React.useState<any[]>(baseColumns);
  const handleResize = (index: number) => (_e: any, { size }: any) => {
    setColumns((prev) => {
      const next = [...prev];
      next[index] = { ...next[index], width: size.width };
      return next;
    });
  };
  const resizableColumns = columns.map((col, index) => ({
    ...col,
    onHeaderCell: (column: any) => ({
      width: column.width,
      onResize: handleResize(index),
      style: { position: "relative" },
    }),
  }));

  const onCopyUrls = async () => {
    const urls = items.map((x) => x.canonical_url || x.url).filter(Boolean).join("\n");
    await navigator.clipboard.writeText(urls);
  };

  const exportUrl = (() => {
    const query = buildQuery(
      {
        search: filters.search || undefined,
        coupons: filters.coupons ?? undefined,
        promotions: filters.promotions ?? undefined,
        brands: filters.brands && filters.brands.length ? filters.brands : undefined,
        products: filters.products && filters.products.length ? filters.products : undefined,
        primary_category: filters.primary_category || undefined,
        vertical: filters.vertical || undefined,
        template_type: filters.template_type || undefined,
        publisher: filters.publisher || undefined,
        status: typeof filters.status === "number" ? filters.status : undefined,
        affiliate_search: filters.affiliate_search || undefined,
        page_status: filters.page_status === undefined ? "all" : filters.page_status,
        page_groups: filters.page_groups && filters.page_groups.length ? filters.page_groups : undefined,
        sort: filters.sort || "last_seen:desc",
      }
    );
    return `${API_BASE}/pages/export.csv?${query}`;
  })();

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
        <div className="hero">
          <div className="icon-container">
            <img src="/sem-catalogue/landing-icon.svg" alt="Landing icon" />
          </div>
          <Typography.Title level={2} style={{ margin: 0 }}>SEM Landing Page Catalogue</Typography.Title>
          <Typography.Text type="secondary">Explore, filter and export SEM landing pages with promotions</Typography.Text>
        </div>

        {/* Loading bar */}
        {loading && <div className="loading-bar" />}

        {/* Filters */}
        <Card title="Advanced Filters" size="small" className="elevate fade-in" style={{ marginBottom: 12 }}>
          <div style={{ display: "flex", flexWrap: "wrap", gap: 12, alignItems: "center" }}>
            {/* Search inputs - equal width */}
            <div style={{ flex: "1 1 200px", minWidth: 180, maxWidth: 280 }}>
              <Input.Search
                allowClear
                placeholder="Filter by URL…"
                onSearch={(v) => setFilters((f) => ({ ...f, search: v || undefined, offset: 0 }))}
                enterButton={<Button className="gradient-btn" icon={<SearchOutlined />} />}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 200px", minWidth: 180, maxWidth: 280 }}>
              <Input.Search
                allowClear
                placeholder="Filter by Affiliate Link…"
                onSearch={(v) => setFilters((f) => ({ ...f, affiliate_search: v || undefined, offset: 0 }))}
                enterButton={<Button className="gradient-btn" icon={<LinkOutlined />} />}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 180px", minWidth: 160, maxWidth: 240 }}>
              <Input.Search
                allowClear
                placeholder="Search by item_id…"
                value={itemIdSearch}
                onChange={(e) => setItemIdSearch(e.target.value)}
                onSearch={searchByItemId}
                enterButton={<Button className="gradient-btn" icon={<BarcodeOutlined />} loading={itemIdLoading} />}
                style={{ width: "100%" }}
              />
            </div>
            {/* Toggles - compact */}
            <Space align="center" size={16} wrap style={{ flex: "0 0 auto" }}>
              <Space align="center" size={6}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>HTTP</Typography.Text>
                <Segmented
                  size="small"
                  className="segmented-gradient"
                  options={[{ label: "200", value: 200 }, { label: "All", value: null }]}
                  value={filters.status as any}
                  onChange={(v) => setFilters((f) => ({ ...f, status: v as any, offset: 0 }))}
                />
              </Space>
              <Space align="center" size={6}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>Status</Typography.Text>
                <Segmented
                  size="small"
                  className="segmented-gradient"
                  options={[{ label: "Active", value: "Active" }, { label: "Paused", value: "Paused" }, { label: "All", value: "all" }]}
                  value={filters.page_status === undefined ? "all" : filters.page_status}
                  onChange={(v) => setFilters((f) => ({ ...f, page_status: v === "all" ? undefined : v as string, offset: 0 }))}
                />
              </Space>
              <Space align="center" size={6}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>Coupons</Typography.Text>
                <Segmented
                  size="small"
                  className="segmented-gradient"
                  options={[{ label: "All", value: "all" }, { label: "Yes", value: "yes" }, { label: "No", value: "no" }]}
                  value={filters.coupons === undefined || filters.coupons === null ? "all" : filters.coupons ? "yes" : "no"}
                  onChange={(v) => {
                    const map: any = { all: undefined, yes: true, no: false };
                    setFilters((f) => ({ ...f, coupons: map[v as string] ?? undefined, offset: 0 }));
                  }}
                />
              </Space>
              <Space align="center" size={6}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>Promos</Typography.Text>
                <Segmented
                  size="small"
                  className="segmented-gradient"
                  options={[{ label: "All", value: "all" }, { label: "Yes", value: "yes" }, { label: "No", value: "no" }]}
                  value={filters.promotions === undefined || filters.promotions === null ? "all" : filters.promotions ? "yes" : "no"}
                  onChange={(v) => {
                    const map: any = { all: undefined, yes: true, no: false };
                    setFilters((f) => ({ ...f, promotions: map[v as string] ?? undefined, offset: 0 }));
                  }}
                />
              </Space>
            </Space>
          </div>

          <div style={{ display: "flex", flexWrap: "wrap", gap: 12, alignItems: "center", marginTop: 12 }}>
            {/* Dropdowns - equal width */}
            <div style={{ flex: "1 1 160px", minWidth: 140, maxWidth: 220 }}>
              <Select
                className={filters.brands && filters.brands.length ? "gradient-border" : undefined}
                mode="multiple"
                showSearch
                allowClear
                placeholder="Brands…"
                optionFilterProp="label"
                value={filters.brands as any}
                onChange={(v) => setFilters((f) => ({ ...f, brands: v as string[], offset: 0 }))}
                options={brandOptions}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 160px", minWidth: 140, maxWidth: 220 }}>
              <Select
                className={filters.primary_category ? "gradient-border" : undefined}
                showSearch
                allowClear
                placeholder="Categories…"
                optionFilterProp="label"
                value={filters.primary_category as any}
                onChange={(v) => setFilters((f) => ({ ...f, primary_category: (v as string | undefined) || undefined, offset: 0 }))}
                options={categoryOptions}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 160px", minWidth: 140, maxWidth: 220 }}>
              <Select
                className={filters.vertical ? "gradient-border" : undefined}
                showSearch
                allowClear
                placeholder="Verticals…"
                optionFilterProp="label"
                value={filters.vertical as any}
                onChange={(v) => setFilters((f) => ({ ...f, vertical: (v as string | undefined) || undefined, offset: 0 }))}
                options={verticalOptions}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 160px", minWidth: 140, maxWidth: 220 }}>
              <Select
                className={filters.page_groups && filters.page_groups.length ? "gradient-border" : undefined}
                mode="multiple"
                showSearch
                allowClear
                placeholder="Page groups…"
                optionFilterProp="label"
                value={filters.page_groups as any}
                onChange={(v) => setFilters((f) => ({ ...f, page_groups: v as string[], offset: 0 }))}
                options={pageGroupOptions}
                style={{ width: "100%" }}
              />
            </div>
            <div style={{ flex: "1 1 140px", minWidth: 120, maxWidth: 180 }}>
              <Select
                className={filters.publisher ? "gradient-border" : undefined}
                showSearch
                allowClear
                placeholder="Publisher…"
                optionFilterProp="label"
                value={filters.publisher as any}
                onChange={(v) => setFilters((f) => ({ ...f, publisher: (v as string | undefined) || undefined, offset: 0 }))}
                options={publisherOptions}
                style={{ width: "100%" }}
              />
            </div>
            <Space size={8} style={{ marginLeft: "auto" }}>
              <Button onClick={onCopyUrls} icon={<CopyOutlined />} size="small">Copy URLs</Button>
              <a href={exportUrl} target="_blank" rel="noreferrer">
                <Button type="primary" className="gradient-btn" icon={<ExportOutlined />} size="small">Export CSV</Button>
              </a>
            </Space>
          </div>
          <div style={{ marginTop: 12, color: "#888", fontSize: 13 }}>
            Showing {(filters.offset || 0) + 1}-{Math.min((filters.offset || 0) + (filters.limit || 50), total)} of {total} pages
          </div>
        </Card>

        <Card size="small" className="elevate fade-in">
          <Table
            rowKey={(r) => r.id}
            columns={resizableColumns as any}
            dataSource={items}
            loading={loading}
            pagination={false}
            size="small"
            bordered
            sticky
            scroll={{ x: 1100 }}
            components={{
              header: {
                cell: ResizableTitle as any,
              },
            }}
            onChange={(pagination, _filters, sorter: any) => {
              if (Array.isArray(sorter)) return;
              const field = sorter?.field as string | undefined;
              const order = sorter?.order as "ascend" | "descend" | undefined;
              if (field && order) {
                setFilters((f) => ({ ...f, sort: `${field}:${order === "ascend" ? "asc" : "desc"}` }));
              }
            }}
          />

          <Divider style={{ margin: "12px 0" }} />
          <Pagination
            current={(filters.offset || 0) / (filters.limit || 50) + 1}
            pageSize={filters.limit}
            total={total}
            showSizeChanger
            pageSizeOptions={[25, 50, 100, 200] as any}
            onChange={(page, pageSize) => setFilters((f) => ({ ...f, offset: (page - 1) * pageSize, limit: pageSize }))}
          />
        </Card>
        <Modal
          open={listModal.open}
          title={listModal.title}
          onCancel={() => setListModal({ open: false, title: "", items: [] })}
          footer={<Button onClick={() => setListModal({ open: false, title: "", items: [] })}>Close</Button>}
        >
          {listModal.note && <Typography.Paragraph type="secondary" style={{ marginTop: 0 }}>{listModal.note}</Typography.Paragraph>}
          <List
            size="small"
            dataSource={listModal.items}
            renderItem={(it) => <List.Item style={{ padding: "6px 0" }}>{it}</List.Item>}
            locale={{ emptyText: "No items" }}
          />
        </Modal>

        <Modal
          open={itemIdResults !== null}
          title={
            <Space>
              <BarcodeOutlined />
              <span>URLs for item_id: {itemIdResults?.product?.item_id || itemIdSearch}</span>
            </Space>
          }
          onCancel={() => setItemIdResults(null)}
          footer={<Button onClick={() => setItemIdResults(null)}>Close</Button>}
          width={800}
        >
          {itemIdResults && (
            <Space direction="vertical" size={16} style={{ width: "100%" }}>
              {itemIdResults.product?.product_name || itemIdResults.product?.brand_name ? (
                <div>
                  <Typography.Text strong>{itemIdResults.product.product_name || itemIdResults.product.brand_name}</Typography.Text>
                  {itemIdResults.product.brand_name && (
                    <Typography.Text type="secondary" style={{ marginLeft: 8 }}>({itemIdResults.product.brand_name})</Typography.Text>
                  )}
                </div>
              ) : null}
              {itemIdResults.pages.length === 0 ? (
                <Typography.Text type="secondary">No URLs found for this item_id.</Typography.Text>
              ) : (
                <>
                  <Typography.Text type="secondary">
                    {itemIdResults.pages.length} URL{itemIdResults.pages.length !== 1 ? "s" : ""} list this product:
                  </Typography.Text>
                  <List
                    size="small"
                    dataSource={itemIdResults.pages}
                    renderItem={(p: any) => (
                      <List.Item
                        actions={[
                          <Link key="view" href={`/page/${p.page_id}`}>View details</Link>,
                        ]}
                      >
                        <List.Item.Meta
                          title={
                            <a href={p.url} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", fontSize: 13 }}>
                              {p.url || p.page_id}
                            </a>
                          }
                          description={p.position ? `Position: ${p.position}` : `Page ID: ${p.page_id}`}
                        />
                      </List.Item>
                    )}
                  />
                </>
              )}
            </Space>
          )}
        </Modal>
    </div>
    </ConfigProvider>
  );
}
