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
import { getApiBase } from "@/src/lib/api";

// Logo mapping for different domains
const DOMAIN_LOGOS: Record<string, string> = {
  "carshieldplans.com": "/catalogue/logos/carshield-logo.png",
  "dollargeek.com": "/catalogue/logos/dollargeek-logo.png", 
  "expertise.com": "/catalogue/logos/expertise-logo.png",
  "forbes.com": "/catalogue/logos/forbes-icon.png",
  "forbeshealth.com": "/catalogue/logos/health-logo.png",
  "gorenewalbyandersen.com": "/catalogue/logos/rewewal-by-andersen-logo.png",
  "usatoday.com": "/catalogue/logos/usat-logo.png",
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
  inventory_source?: "airtable" | "manual";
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
  item_id?: string;
  coupons?: boolean | null;
  promotions?: boolean | null;
  brands?: string[];
  products?: string[];
  primary_category?: string;
  vertical?: string;
  department?: string;
  template_type?: string;
  publisher?: string;
  status?: number | null;
  page_status?: string;
  page_groups?: string[];
  limit?: number;
  offset?: number;
  sort?: string;
  inventory_scope?: "all" | "airtable" | "manual";
  /**
   * Latest-extract hideProduct coverage:
   * yes = has non-active listing(s); no = flag present, all active; unknown = no flag yet.
   */
  hidden_listings?: "yes" | "no" | "unknown";
};


export default function HomePage() {
  const [filters, setFilters] = React.useState<Filters>({
    limit: 50,
    offset: 0,
    status: 200,
    promotions: null,
    coupons: null,
    page_status: "Active",
    inventory_scope: "all",
  });
  const [data, setData] = React.useState<PagesResponse>({ items: [], total: 0, limit: 50, offset: 0 });
  const [loading, setLoading] = React.useState(false);
  const [facets, setFacets] = React.useState<{ brands: string[]; primary_categories: string[]; verticals: string[]; departments: string[]; page_groups: Array<{name: string; count: number}> }>({ brands: [], primary_categories: [], verticals: [], departments: [], page_groups: [] });
  const [listModal, setListModal] = React.useState<{
    open: boolean;
    title: string;
    note?: string;
    brands?: string[];
    products?: string[];
    itemIds?: string[];
    items?: string[]; // generic single-column list (e.g. page groups)
  }>({ open: false, title: "" });

  const fetchPages = React.useCallback(async () => {
    setLoading(true);
    const query = buildQuery(
      {
        search: filters.search || undefined,
        affiliate_search: filters.affiliate_search || undefined,
        item_id: filters.item_id || undefined,
        coupons: filters.coupons ?? undefined,
        promotions: filters.promotions ?? undefined,
        brands: filters.brands && filters.brands.length ? filters.brands : undefined,
        products: filters.products && filters.products.length ? filters.products : undefined,
        primary_category: filters.primary_category || undefined,
        vertical: filters.vertical || undefined,
        department: filters.department || undefined,
        template_type: filters.template_type || undefined,
        publisher: filters.publisher || undefined,
        status: filters.status,
        page_status: filters.page_status === undefined ? "all" : filters.page_status,
        page_groups: filters.page_groups && filters.page_groups.length ? filters.page_groups : undefined,
        inventory_scope: filters.inventory_scope || "all",
        hidden_listings: filters.hidden_listings || undefined,
        limit: filters.limit ?? 50,
        offset: filters.offset ?? 0,
        sort: filters.sort || "last_seen:desc",
      }
    );
    const res = await axios.get<PagesResponse>(`${getApiBase()}/pages?${query}`);
    setData(res.data);
    setLoading(false);
  }, [filters]);

  React.useEffect(() => {
    fetchPages();
  }, [fetchPages]);

  // Load global facets so filters search across all rows, not just the current page
  React.useEffect(() => {
    (async () => {
      try {
        const [facetsRes, groupsRes] = await Promise.all([
          axios.get(`${getApiBase()}/facets`),
          axios.get(`${getApiBase()}/page-groups`)
        ]);
        setFacets({
          brands: facetsRes.data?.brands || [],
          primary_categories: facetsRes.data?.primary_categories || [],
          verticals: facetsRes.data?.verticals || [],
          departments: facetsRes.data?.departments || [],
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
    { label: "USA Today", value: "usatoday.com" },
  ];

  const baseColumns: ColumnsType<PageItem> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      sorter: true,
      width: 460,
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
            {r.airtable_id ? (
              <Tooltip title="In Airtable">
                <div style={{
                  width: 6,
                  height: 6,
                  borderRadius: "50%",
                  backgroundColor: "#22c55e",
                  flexShrink: 0
                }} />
              </Tooltip>
            ) : r.inventory_source === "manual" ? (
              <Tooltip title="Direct-add SEM page (not in Airtable)">
                <div style={{
                  width: 6,
                  height: 6,
                  borderRadius: "50%",
                  backgroundColor: "#3b82f6",
                  flexShrink: 0
                }} />
              </Tooltip>
            ) : null}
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
        return (
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({
            open: true,
            title: "Brands, Products & IDs",
            brands: r.brand_list || [],
            products: r.product_list || [],
            itemIds: r.item_ids || [],
            note: r.page_type === "single_product" ? "Single product page" : undefined,
          })}>{count}</Button>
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
        return (
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({
            open: true,
            title: "Brands, Products & IDs",
            brands: r.brand_list || [],
            products: r.product_list || [],
            itemIds: r.item_ids || [],
            note: r.page_type === "single_product" ? "Single product page" : undefined,
          })}>{count}</Button>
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
          <Button size="small" type="primary" ghost shape="round" onClick={() => setListModal({
            open: true,
            title: "Brands, Products & IDs",
            brands: r.brand_list || [],
            products: r.product_list || [],
            itemIds: ids,
          })}>{ids.length}</Button>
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
        if (r.sessions === null || r.sessions === undefined) {
          return (
            <Tooltip title="No session count for this sync (not the same as zero)">
              <span style={{ color: "#9ca3af", fontSize: 12 }}>NA</span>
            </Tooltip>
          );
        }
        return <span>{Number(r.sessions).toLocaleString()}</span>;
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
        item_id: filters.item_id || undefined,
        page_status: filters.page_status === undefined ? "all" : filters.page_status,
        page_groups: filters.page_groups && filters.page_groups.length ? filters.page_groups : undefined,
        inventory_scope: filters.inventory_scope || "all",
        hidden_listings: filters.hidden_listings || undefined,
        sort: filters.sort || "last_seen:desc",
      }
    );
    return `${getApiBase()}/pages/export.csv?${query}`;
  })();

  const exportFullUrl = (() => {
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
        item_id: filters.item_id || undefined,
        page_status: filters.page_status === undefined ? "all" : filters.page_status,
        page_groups: filters.page_groups && filters.page_groups.length ? filters.page_groups : undefined,
        inventory_scope: filters.inventory_scope || "all",
        hidden_listings: filters.hidden_listings || undefined,
        sort: filters.sort || "last_seen:desc",
      }
    );
    return `${getApiBase()}/pages/export-full.csv?${query}`;
  })();

  return (
    <ConfigProvider theme={{ token: { colorPrimary: "#ea580c", borderRadius: 10 } }}>
      <div className="cx-scope cx-ember" style={{ maxWidth: 1600, margin: "0 auto", padding: "28px 24px 48px" }}>
        {/* Merged header + filters card */}
        <Card className="cx-card" styles={{ body: { padding: "24px 20px" } }} style={{ marginBottom: 14 }}>
          <div style={{ display: "flex", justifyContent: "space-between", gap: 16, flexWrap: "wrap", alignItems: "flex-start" }}>
            <div>
              <h1 style={{ margin: 0, fontSize: 27, fontWeight: 800, letterSpacing: "-0.02em", lineHeight: 1.2 }}>
                SEM Landing Page <span className="cx-gradient-text">Catalogue</span>
              </h1>
              <Typography.Text style={{ fontSize: 13, color: "#64748b" }}>
                Explore, filter and export SEM landing pages with promotions
              </Typography.Text>
            </div>
            <Space size={8}>
              <Button onClick={onCopyUrls} icon={<CopyOutlined />} size="small">Copy URLs</Button>
              <a href={exportUrl} target="_blank" rel="noreferrer">
                <Button className="cx-btn-gradient" icon={<ExportOutlined />} size="small">Export CSV</Button>
              </a>
              <a href={exportFullUrl} target="_blank" rel="noreferrer">
                <Button icon={<ExportOutlined />} size="small">Export full ({total})</Button>
              </a>
            </Space>
          </div>
          <div className="cx-accent" style={{ margin: "18px 0 20px" }} />
          <div className="filters-grid">
            {/* Row 1: Search inputs */}
            <div className="filters-row-1">
              <div style={{ gridColumn: "span 4" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by URL…"
                  onSearch={(v) => setFilters((f) => ({ ...f, search: v || undefined, offset: 0 }))}
                  enterButton={<Button className="cx-btn-gradient" icon={<SearchOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <div style={{ gridColumn: "span 4" }}>
                <Input.Search
                  allowClear
                  placeholder="Filter by Affiliate Link…"
                  onSearch={(v) => setFilters((f) => ({ ...f, affiliate_search: v || undefined, offset: 0 }))}
                  enterButton={<Button className="cx-btn-gradient" icon={<LinkOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
              <div style={{ gridColumn: "span 4" }}>
                <Input.Search
                  allowClear
                  placeholder="Search by item_id…"
                  onSearch={(v) => setFilters((f) => ({ ...f, item_id: (v || "").trim() || undefined, offset: 0 }))}
                  enterButton={<Button className="cx-btn-gradient" icon={<BarcodeOutlined />} />}
                  style={{ width: "100%" }}
                />
              </div>
            </div>

            {/* Row 2: Dropdowns (categorisation) */}
            <div className="filters-row-2">
              <div style={{ gridColumn: "span 2" }}>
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
              <div style={{ gridColumn: "span 2" }}>
                <Select
                  className={filters.department ? "gradient-border" : undefined}
                  showSearch
                  allowClear
                  placeholder="Department…"
                  optionFilterProp="label"
                  value={filters.department as any}
                  onChange={(v) => setFilters((f) => ({ ...f, department: (v as string | undefined) || undefined, offset: 0 }))}
                  options={(facets.departments || []).map((d) => ({ label: d, value: d }))}
                  style={{ width: "100%" }}
                />
              </div>
              <div style={{ gridColumn: "span 2" }}>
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
              <div style={{ gridColumn: "span 2" }}>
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
              <div style={{ gridColumn: "span 2" }}>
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
              <div style={{ gridColumn: "span 2" }}>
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
            </div>

            {/* Row 3: Toggle pills — single horizontal row */}
            <div className="filters-row-toggles">
              <div className="filter-toggle">
                <span className="filter-toggle-label">Source</span>
                <Segmented
                  className="segmented-gradient"
                  options={[
                    { label: "All", value: "all" },
                    { label: "Airtable", value: "airtable" },
                    { label: "Direct add", value: "manual" },
                  ]}
                  value={filters.inventory_scope || "all"}
                  onChange={(v) => setFilters((f) => ({ ...f, inventory_scope: v as Filters["inventory_scope"], offset: 0 }))}
                />
              </div>
              <div className="filter-toggle">
                <span className="filter-toggle-label">HTTP</span>
                <Segmented
                  className="segmented-gradient"
                  options={[{ label: "200", value: 200 }, { label: "All", value: null }]}
                  value={filters.status as any}
                  onChange={(v) => setFilters((f) => ({ ...f, status: v as any, offset: 0 }))}
                />
              </div>
              <div className="filter-toggle">
                <span className="filter-toggle-label">Status</span>
                <Segmented
                  className="segmented-gradient"
                  options={[{ label: "Active", value: "Active" }, { label: "Paused", value: "Paused" }, { label: "All", value: "all" }]}
                  value={filters.page_status === undefined ? "all" : filters.page_status}
                  onChange={(v) => setFilters((f) => ({ ...f, page_status: v === "all" ? undefined : v as string, offset: 0 }))}
                />
              </div>
              <div className="filter-toggle">
                <span className="filter-toggle-label">Coupons</span>
                <Segmented
                  className="segmented-gradient"
                  options={[{ label: "All", value: "all" }, { label: "Yes", value: "yes" }, { label: "No", value: "no" }]}
                  value={filters.coupons === undefined || filters.coupons === null ? "all" : filters.coupons ? "yes" : "no"}
                  onChange={(v) => {
                    const map: any = { all: undefined, yes: true, no: false };
                    setFilters((f) => ({ ...f, coupons: map[v as string] ?? undefined, offset: 0 }));
                  }}
                />
              </div>
              <div className="filter-toggle">
                <span className="filter-toggle-label">Promos</span>
                <Segmented
                  className="segmented-gradient"
                  options={[{ label: "All", value: "all" }, { label: "Yes", value: "yes" }, { label: "No", value: "no" }]}
                  value={filters.promotions === undefined || filters.promotions === null ? "all" : filters.promotions ? "yes" : "no"}
                  onChange={(v) => {
                    const map: any = { all: undefined, yes: true, no: false };
                    setFilters((f) => ({ ...f, promotions: map[v as string] ?? undefined, offset: 0 }));
                  }}
                />
              </div>
              <div className="filter-toggle">
                <Tooltip title="Filters which pages appear (not product dropdown options). Yes = has hideProduct/hidden listings. Active = flag present, none hidden. Missing = older extracts without the hidden flag yet.">
                  <span className="filter-toggle-label">Non-active</span>
                </Tooltip>
                <Segmented
                  className="segmented-gradient"
                  options={[
                    { label: "All", value: "all" },
                    { label: "Yes", value: "yes" },
                    { label: "Active", value: "no" },
                    { label: "Missing", value: "unknown" },
                  ]}
                  value={filters.hidden_listings || "all"}
                  onChange={(v) => {
                    const val = v as string;
                    setFilters((f) => ({
                      ...f,
                      hidden_listings: val === "all" ? undefined : (val as Filters["hidden_listings"]),
                      offset: 0,
                    }));
                  }}
                />
              </div>
            </div>
          </div>
          <div style={{ marginTop: 14 }}>
            <Typography.Text style={{ fontSize: 12.5, color: "#64748b" }}>
              Showing {(filters.offset || 0) + 1}-{Math.min((filters.offset || 0) + (filters.limit || 50), total)} of {total} pages
            </Typography.Text>
          </div>
        </Card>

        <Card size="small" className="cx-card cx-row-zebra" styles={{ body: { padding: 12 } }}>
          {loading && <div className="cx-loading" style={{ marginBottom: 10 }} />}
          <ConfigProvider
            theme={{
              components: {
                Table: {
                  headerBg: "#ea580c",
                  headerColor: "#ffffff",
                  headerSortActiveBg: "#c2410c",
                  headerSortHoverBg: "#f97316",
                  headerSplitColor: "rgba(255,255,255,0.22)",
                  borderColor: "#e6ebf2",
                },
              },
            }}
          >
            <Table
              rowKey={(r: PageItem) => r.id}
              columns={resizableColumns as any}
              dataSource={items}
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
          </ConfigProvider>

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
          className="cx-scope cx-ember"
          open={listModal.open}
          title={listModal.title}
          width={760}
          onCancel={() => setListModal({ open: false, title: "" })}
          footer={<Button onClick={() => setListModal({ open: false, title: "" })}>Close</Button>}
        >
          {listModal.note && <Typography.Paragraph type="secondary" style={{ marginTop: 0 }}>{listModal.note}</Typography.Paragraph>}
          {listModal.items ? (
            <List
              size="small"
              dataSource={listModal.items}
              renderItem={(it) => <List.Item style={{ padding: "4px 0" }}>{it}</List.Item>}
              locale={{ emptyText: "None" }}
            />
          ) : (
          <Row gutter={16}>
            <Col span={8}>
              <Typography.Text strong style={{ display: "block", marginBottom: 6 }}>Brands</Typography.Text>
              <List
                size="small"
                dataSource={listModal.brands || []}
                renderItem={(it) => <List.Item style={{ padding: "4px 0" }}>{it}</List.Item>}
                locale={{ emptyText: "None" }}
              />
            </Col>
            <Col span={8} style={{ borderLeft: "1px solid #f0f0f0" }}>
              <Typography.Text strong style={{ display: "block", marginBottom: 6 }}>Products</Typography.Text>
              <List
                size="small"
                dataSource={listModal.products || []}
                renderItem={(it) => <List.Item style={{ padding: "4px 0" }}>{it}</List.Item>}
                locale={{ emptyText: "None" }}
              />
            </Col>
            <Col span={8} style={{ borderLeft: "1px solid #f0f0f0" }}>
              <Typography.Text strong style={{ display: "block", marginBottom: 6 }}>Product IDs</Typography.Text>
              <List
                size="small"
                dataSource={listModal.itemIds || []}
                renderItem={(it) => (
                  <List.Item style={{ padding: "4px 0", fontFamily: "monospace", fontSize: 12 }}>{it}</List.Item>
                )}
                locale={{ emptyText: "None" }}
              />
            </Col>
          </Row>
          )}
        </Modal>
    </div>
    </ConfigProvider>
  );
}
