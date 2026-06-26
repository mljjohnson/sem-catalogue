"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import {
  Card, Typography, Select, Button, Space, Tag, Table, Pagination,
  ConfigProvider, message, InputNumber, Modal, Segmented, Tooltip,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import axios from "axios";
import {
  PlayCircleFilled, ExperimentOutlined, ThunderboltOutlined, CheckCircleFilled, CloseCircleFilled,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type Region = "us" | "uk" | "ca" | "au" | "all";

// Country picker shown as flag buttons. "all" is Worldwide (the default) and
// uses a globe instead of a flag.
const REGION_OPTIONS: { value: Region; flag: string; label: string }[] = [
  { value: "all", flag: "🌍", label: "Worldwide" },
  { value: "us", flag: "🇺🇸", label: "US" },
  { value: "uk", flag: "🇬🇧", label: "UK" },
  { value: "ca", flag: "🇨🇦", label: "Canada" },
  { value: "au", flag: "🇦🇺", label: "Australia" },
];

type TodoItem = {
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  page_type: string | null;
  team: string | null;
  channel: string | null;
  airtable_id: string | null;
  status: "untried" | "failed" | "catalogued";
  latest_run_id: number | null;
};

type Bucket = "uncatalogued" | "failed" | "all";

function urlLabel(url: string) {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch { return url; }
}

export default function TodoPage() {
  const router = useRouter();
  const [items, setItems] = React.useState<TodoItem[]>([]);
  const [total, setTotal] = React.useState(0);
  const [loading, setLoading] = React.useState(false);
  const [region, setRegion] = React.useState<Region>("all");
  const [bucket, setBucket] = React.useState<Bucket>("uncatalogued");
  const [vertical, setVertical] = React.useState<string | undefined>(undefined);
  const [primary_category, setPrimaryCategory] = React.useState<string | undefined>(undefined);
  const [pageType, setPageType] = React.useState<string | undefined>(undefined);
  const [page, setPage] = React.useState(1);
  const [pageSize, setPageSize] = React.useState(50);
  const [verticals, setVerticals] = React.useState<string[]>([]);
  const [categories, setCategories] = React.useState<string[]>([]);
  const [categoriesByVertical, setCategoriesByVertical] = React.useState<Record<string, string[]>>({});
  const [pageTypes, setPageTypes] = React.useState<string[]>([]);
  const [selected, setSelected] = React.useState<React.Key[]>([]);
  const [cataloguing, setCataloguing] = React.useState(false);
  const [sampleOpen, setSampleOpen] = React.useState(false);
  const [sampleN, setSampleN] = React.useState(20);
  const [sampleVertical, setSampleVertical] = React.useState<string | undefined>(undefined);
  const [sampleCategory, setSampleCategory] = React.useState<string | undefined>(undefined);
  const [samplePageType, setSamplePageType] = React.useState<string | undefined>(undefined);
  const [sampleStratifyBy, setSampleStratifyBy] = React.useState<"category" | "vertical" | "page_type" | "none">("category");
  const [sampleBucket, setSampleBucket] = React.useState<Bucket>("uncatalogued");
  const [sampleRegion, setSampleRegion] = React.useState<Region>("us");

  // When the modal opens, prefill from the current page filters so it feels
  // continuous with what the user was looking at.
  const openSampleModal = () => {
    setSampleVertical(vertical);
    setSampleCategory(primary_category);
    setSamplePageType(pageType);
    setSampleBucket(bucket);
    setSampleRegion(region);
    setSampleOpen(true);
  };

  React.useEffect(() => {
    axios.get(`${API_BASE}/content-api/pages/facets`).then((r) => {
      setVerticals(r.data.verticals || []);
      setCategories(r.data.primary_categories || []);
      setCategoriesByVertical(r.data.vertical_categories || {});
      setPageTypes(r.data.page_types || []);
    }).catch(() => {});
  }, []);

  const fetchData = React.useCallback(async () => {
    setLoading(true);
    try {
      const params = new URLSearchParams();
      params.set("bucket", bucket);
      params.set("region", region);
      if (vertical) params.set("vertical", vertical);
      if (primary_category) params.set("primary_category", primary_category);
      if (pageType) params.set("page_type", pageType);
      params.set("limit", String(pageSize));
      params.set("offset", String((page - 1) * pageSize));
      const res = await axios.get(`${API_BASE}/content-api/todo?${params.toString()}`);
      setItems(res.data.items);
      setTotal(res.data.total);
    } catch (e) {
      message.error("Failed to load");
      setItems([]); setTotal(0);
    } finally {
      setLoading(false);
    }
  }, [bucket, region, vertical, primary_category, pageType, page, pageSize]);

  React.useEffect(() => { fetchData(); }, [fetchData]);

  // Category options cascade off the selected Vertical. With no vertical chosen,
  // fall back to the full category list so the dropdown is still usable.
  const categoryOptions = React.useMemo(() => {
    const list = vertical ? (categoriesByVertical[vertical] ?? []) : categories;
    return list.map((x) => ({ label: x, value: x }));
  }, [vertical, categoriesByVertical, categories]);

  // When the vertical changes, drop a category selection that no longer belongs
  // to it so the two filters can't contradict each other.
  const handleVerticalChange = (v: string | undefined) => {
    setVertical(v);
    if (primary_category) {
      const allowed = v ? (categoriesByVertical[v] ?? []) : categories;
      if (!allowed.includes(primary_category)) setPrimaryCategory(undefined);
    }
    setPage(1);
  };

  const handleSample = async () => {
    setSampleOpen(false);
    setLoading(true);
    try {
      const res = await axios.post(`${API_BASE}/content-api/todo/sample`, {
        n: sampleN,
        region: sampleRegion,
        bucket: sampleBucket,
        vertical: sampleVertical,
        primary_category: sampleCategory,
        page_type: samplePageType,
        stratify_by: sampleStratifyBy,
      });
      const sample = res.data.items as TodoItem[];
      setItems(sample);
      setTotal(sample.length);
      setSelected(sample.map((s) => s.page_id));
      message.success(
        `Sampled ${sample.length} URLs across ${res.data.groups_covered} ${sampleStratifyBy === "none" ? "" : sampleStratifyBy + " "}group${res.data.groups_covered === 1 ? "" : "s"}`,
      );
    } catch (e) {
      message.error("Sample failed");
    } finally {
      setLoading(false);
    }
  };

  const handleCatalogue = async () => {
    const urls = items.filter((i) => selected.includes(i.page_id)).map((i) => i.url);
    if (!urls.length) {
      message.warning("Select URLs first");
      return;
    }
    // Immediate feedback — for large batches the POST itself takes a few
    // seconds (DB insert per row + background-task scheduling). Without this
    // the user clicks Catalogue and sees nothing happen until the redirect.
    setCataloguing(true);
    const hide = message.loading(
      `Queuing ${urls.length} URL${urls.length === 1 ? "" : "s"}…`,
      0, // sticky — we dismiss it manually
    );
    try {
      const res = await axios.post(`${API_BASE}/content-api/todo/catalogue`, { urls });
      const ids = (res.data.runs || []).map((r: { id: number }) => r.id).filter(Boolean);
      hide();
      message.success(`Queued ${res.data.queued} extractions — opening progress…`);
      setSelected([]);
      if (ids.length) {
        router.push(`/content/progress?ids=${ids.join(",")}`);
      } else {
        fetchData();
      }
    } catch (e) {
      hide();
      message.error("Failed to queue");
    } finally {
      setCataloguing(false);
    }
  };

  const columns: ColumnsType<TodoItem> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space direction="vertical" size={2} style={{ width: "100%" }}>
          <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>
            {urlLabel(u)}
          </a>
          <Space size={6} wrap>
            {r.vertical && <Tag style={{ fontSize: 10 }}>{r.vertical}</Tag>}
            {r.primary_category && <Tag style={{ fontSize: 10 }}>{r.primary_category}</Tag>}
            {r.page_type && <Tag style={{ fontSize: 10 }} color="blue">{r.page_type}</Tag>}
          </Space>
        </Space>
      ),
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      width: 200,
      render: (s: string, r) => {
        if (s === "failed") {
          return (
            <Space size={4}>
              <Tag color="red"><CloseCircleFilled /> Failed</Tag>
              {r.latest_run_id && (
                <a href={`/catalogue/content/runs?run=${r.latest_run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#6366f1" }}>
                  Run #{r.latest_run_id} ↗
                </a>
              )}
            </Space>
          );
        }
        if (s === "catalogued") return <Tag color="green"><CheckCircleFilled /> Catalogued</Tag>;
        return <Tag>Untried</Tag>;
      },
    },
  ];

  return (
    <ConfigProvider>
      <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
        <NavBar active="todo" />

        <div style={{ marginBottom: 12 }}>
          <Title level={3} style={{ margin: 0 }}>To do</Title>
          <Text type="secondary">Pages in the catalogue that haven't been extracted, or where the last attempt failed.</Text>
          <div className="title-accent" style={{ marginTop: 8 }} />
        </div>

        <Card
          size="small"
          className="elevate fade-in"
          style={{ marginTop: 20, marginBottom: 24 }}
          title={
            <Space style={{ width: "100%", justifyContent: "space-between" }}>
              <Space size={12} align="center">
                <span>Filters</span>
                <Text type="secondary" style={{ fontWeight: 400, fontSize: 13 }}>
                  {total.toLocaleString()} pages
                </Text>
              </Space>
              <Space size={6}>
                <Button icon={<ThunderboltOutlined />} onClick={openSampleModal}>
                  Auto-sample…
                </Button>
                <Button
                  type="primary"
                  className="gradient-btn"
                  icon={<PlayCircleFilled />}
                  disabled={selected.length === 0 || cataloguing}
                  loading={cataloguing}
                  onClick={handleCatalogue}
                >
                  {cataloguing
                    ? `Queuing ${selected.length}…`
                    : `Catalogue ${selected.length > 0 ? `(${selected.length})` : ""}`}
                </Button>
              </Space>
            </Space>
          }
        >
          <div style={{ display: "grid", gridTemplateColumns: "repeat(12, 1fr)", gap: 12 }}>
            <div style={{ gridColumn: "span 3" }}>
              <Segmented
                block
                value={bucket}
                onChange={(v) => { setBucket(v as Bucket); setPage(1); }}
                options={[
                  { label: "Untried", value: "uncatalogued" },
                  { label: "Failed", value: "failed" },
                  { label: "All", value: "all" },
                ]}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Vertical"
                style={{ width: "100%" }}
                value={vertical}
                onChange={handleVerticalChange}
                options={verticals.map((x) => ({ label: x, value: x }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear
                placeholder={vertical ? "Category" : "Category (all verticals)"}
                style={{ width: "100%" }}
                value={primary_category}
                onChange={(v) => { setPrimaryCategory(v); setPage(1); }}
                options={categoryOptions}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Page type"
                style={{ width: "100%" }}
                value={pageType}
                onChange={(v) => { setPageType(v); setPage(1); }}
                options={pageTypes.map((x) => ({ label: x, value: x }))}
              />
            </div>
            <div style={{ gridColumn: "span 12", display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
              <Text type="secondary" style={{ fontSize: 12, marginRight: 4 }}>Country</Text>
              {REGION_OPTIONS.map((opt) => {
                const active = region === opt.value;
                return (
                  <Tooltip key={opt.value} title={opt.label}>
                    <button
                      type="button"
                      aria-label={opt.label}
                      aria-pressed={active}
                      onClick={() => { setRegion(opt.value); setPage(1); }}
                      style={{
                        display: "inline-flex", alignItems: "center", gap: 6,
                        fontSize: 13, fontWeight: 600,
                        background: active ? "#eff6ff" : "#fff",
                        color: active ? "#1d4ed8" : "#475569",
                        border: `1px solid ${active ? "#bfdbfe" : "#e2e8f0"}`,
                        borderRadius: 8, padding: "4px 12px",
                        cursor: "pointer", lineHeight: 1.4,
                        opacity: active ? 1 : 0.7,
                      }}
                    >
                      <span style={{ fontSize: 16 }}>{opt.flag}</span>
                      {opt.label}
                    </button>
                  </Tooltip>
                );
              })}
            </div>
          </div>
        </Card>

        <Card size="small" className="elevate fade-in" styles={{ body: { padding: 0 } }}>
          {loading && <div className="loading-bar" />}
          <ConfigProvider
            theme={{
              components: {
                Table: {
                  headerBg: "#1d4ed8",
                  headerColor: "#ffffff",
                  headerSortActiveBg: "#1e40af",
                  headerSortHoverBg: "#1e40af",
                  headerSplitColor: "rgba(255,255,255,0.25)",
                },
              },
            }}
          >
            <Table<TodoItem>
              dataSource={items}
              columns={columns}
              rowKey={(r) => r.page_id}
              pagination={false}
              size="small"
              loading={loading}
              rowSelection={{
                selectedRowKeys: selected,
                onChange: (k) => setSelected(k),
                preserveSelectedRowKeys: true,
              }}
            />
          </ConfigProvider>
          <div style={{ padding: "12px 16px", display: "flex", justifyContent: "flex-end" }}>
            <Pagination
              current={page}
              pageSize={pageSize}
              total={total}
              onChange={(p, ps) => { setPage(p); setPageSize(ps); }}
              showSizeChanger
              size="small"
            />
          </div>
        </Card>

        <Modal
          open={sampleOpen}
          title="Auto-sample"
          onCancel={() => setSampleOpen(false)}
          onOk={handleSample}
          okText="Sample"
          width={560}
        >
          <Space direction="vertical" style={{ width: "100%" }} size={14}>
            <Text type="secondary">
              Pick N URLs at random from the to-do queue. Optionally narrow by
              vertical/category and choose how the sample is spread across groups.
            </Text>

            <div style={{ display: "grid", gridTemplateColumns: "120px 1fr", gap: 10, alignItems: "center" }}>
              <Text>Sample size</Text>
              <InputNumber min={1} max={200} value={sampleN} onChange={(v) => setSampleN(Number(v) || 1)} style={{ width: 120 }} />

              <Text>Source bucket</Text>
              <Segmented
                value={sampleBucket}
                onChange={(v) => setSampleBucket(v as Bucket)}
                options={[
                  { label: "Untried", value: "uncatalogued" },
                  { label: "Failed", value: "failed" },
                  { label: "All", value: "all" },
                ]}
              />

              <Text>Region</Text>
              <Select
                style={{ width: "100%" }}
                value={sampleRegion}
                onChange={(v) => setSampleRegion(v as Region)}
                options={[
                  { label: "US (default)", value: "us" },
                  { label: "UK", value: "uk" },
                  { label: "Canada", value: "ca" },
                  { label: "Australia", value: "au" },
                  { label: "All regions", value: "all" },
                ]}
              />

              <Text>Vertical</Text>
              <Select
                allowClear showSearch placeholder="Any vertical"
                style={{ width: "100%" }}
                value={sampleVertical}
                onChange={setSampleVertical}
                options={verticals.map((x) => ({ label: x, value: x }))}
              />

              <Text>Category</Text>
              <Select
                allowClear showSearch placeholder="Any category"
                style={{ width: "100%" }}
                value={sampleCategory}
                onChange={setSampleCategory}
                options={categories.map((x) => ({ label: x, value: x }))}
              />

              <Text>Page type</Text>
              <Select
                allowClear showSearch placeholder="Any page type"
                style={{ width: "100%" }}
                value={samplePageType}
                onChange={setSamplePageType}
                options={pageTypes.map((x) => ({ label: x, value: x }))}
              />

              <Text>Spread by</Text>
              <Segmented
                value={sampleStratifyBy}
                onChange={(v) => setSampleStratifyBy(v as "category" | "vertical" | "page_type" | "none")}
                options={[
                  { label: "Category", value: "category" },
                  { label: "Vertical", value: "vertical" },
                  { label: "Page type", value: "page_type" },
                  { label: "Pure random", value: "none" },
                ]}
              />
            </div>

            <Text type="secondary" style={{ fontSize: 11 }}>
              {sampleStratifyBy === "category"
                ? "Sample is distributed proportionally across each (vertical, category) bucket so smaller buckets aren't crowded out."
                : sampleStratifyBy === "vertical"
                ? "Sample is distributed proportionally across verticals."
                : sampleStratifyBy === "page_type"
                ? "Sample is distributed proportionally across page types."
                : "Pure random — no stratification."}
            </Text>
          </Space>
        </Modal>
      </div>
    </ConfigProvider>
  );
}
