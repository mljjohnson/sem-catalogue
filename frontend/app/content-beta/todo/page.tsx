"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import {
  Card, Typography, Select, Button, Space, Tag, Table, Pagination,
  ConfigProvider, message, InputNumber, Modal, Segmented,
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
  const [region, setRegion] = React.useState<Region>("us");
  const [bucket, setBucket] = React.useState<Bucket>("uncatalogued");
  const [vertical, setVertical] = React.useState<string | undefined>(undefined);
  const [primary_category, setPrimaryCategory] = React.useState<string | undefined>(undefined);
  const [pageType, setPageType] = React.useState<string | undefined>(undefined);
  const [page, setPage] = React.useState(1);
  const [pageSize, setPageSize] = React.useState(50);
  const [verticals, setVerticals] = React.useState<string[]>([]);
  const [categories, setCategories] = React.useState<string[]>([]);
  const [pageTypes, setPageTypes] = React.useState<string[]>([]);
  const [selected, setSelected] = React.useState<React.Key[]>([]);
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
    axios.get(`${API_BASE}/content-beta-api/pages/facets`).then((r) => {
      setVerticals(r.data.verticals || []);
      setCategories(r.data.primary_categories || []);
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
      const res = await axios.get(`${API_BASE}/content-beta-api/todo?${params.toString()}`);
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

  const handleSample = async () => {
    setSampleOpen(false);
    setLoading(true);
    try {
      const res = await axios.post(`${API_BASE}/content-beta-api/todo/sample`, {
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
    try {
      const res = await axios.post(`${API_BASE}/content-beta-api/todo/catalogue`, { urls });
      const ids = (res.data.runs || []).map((r: { id: number }) => r.id).filter(Boolean);
      message.success(`Queued ${res.data.queued} extractions`);
      setSelected([]);
      if (ids.length) {
        router.push(`/content-beta/progress?ids=${ids.join(",")}`);
      } else {
        fetchData();
      }
    } catch (e) {
      message.error("Failed to queue");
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
                <a href={`/catalogue/content-beta/runs?run=${r.latest_run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11, color: "#6366f1" }}>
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
          style={{ marginBottom: 12 }}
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
                  disabled={selected.length === 0}
                  onClick={handleCatalogue}
                >
                  Catalogue {selected.length > 0 ? `(${selected.length})` : ""}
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
                onChange={(v) => { setVertical(v); setPage(1); }}
                options={verticals.map((x) => ({ label: x, value: x }))}
              />
            </div>
            <div style={{ gridColumn: "span 3" }}>
              <Select
                showSearch allowClear placeholder="Category"
                style={{ width: "100%" }}
                value={primary_category}
                onChange={(v) => { setPrimaryCategory(v); setPage(1); }}
                options={categories.map((x) => ({ label: x, value: x }))}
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
            <div style={{ gridColumn: "span 12", display: "grid", gridTemplateColumns: "repeat(12, 1fr)", gap: 12 }}>
              <div style={{ gridColumn: "span 3" }}>
                <Select
                  style={{ width: "100%" }}
                  value={region}
                  onChange={(v) => { setRegion(v as Region); setPage(1); }}
                  options={[
                    { label: "US (default)", value: "us" },
                    { label: "UK", value: "uk" },
                    { label: "Canada", value: "ca" },
                    { label: "Australia", value: "au" },
                    { label: "All regions", value: "all" },
                  ]}
                />
              </div>
            </div>
          </div>
        </Card>

        <Card size="small" className="elevate fade-in" styles={{ body: { padding: 0 } }}>
          {loading && <div className="loading-bar" />}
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
