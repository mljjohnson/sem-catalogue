"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card,
  Typography,
  Table,
  Tag,
  Space,
  Button,
  Tooltip,
  Input,
  Progress,
  Switch,
  message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ArrowRightOutlined,
  SearchOutlined,
  ReloadOutlined,
  CheckCircleFilled,
  ExclamationCircleFilled,
  ClockCircleOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type PathStatus = "untested" | "in_progress" | "done" | "needs_work";

type Region = "us" | "uk" | "ca" | "au";

type ReviewCombination = {
  region: Region;
  vertical: string;
  page_type: string;
  page_count: number;
  pool_size: number;
  catalogued: number;
  validated: number;
  reviewed: number;
  path_status: PathStatus | null;
  path_notes: string | null;
  last_tested_at: string | null;
};

const REGION_COLORS: Record<Region, { bg: string; border: string; color: string }> = {
  us: { bg: "#eff6ff", border: "#bfdbfe", color: "#1d4ed8" },
  uk: { bg: "#fdf4ff", border: "#f5d0fe", color: "#a21caf" },
  ca: { bg: "#fff7ed", border: "#fed7aa", color: "#c2410c" },
  au: { bg: "#ecfdf5", border: "#a7f3d0", color: "#047857" },
};

const REGION_LABELS: Record<Region, string> = {
  us: "US",
  uk: "UK",
  ca: "CA",
  au: "AU",
};

const STATUS_COLORS: Record<PathStatus, string> = {
  untested: "default",
  in_progress: "blue",
  done: "green",
  needs_work: "red",
};

const STATUS_LABELS: Record<PathStatus, string> = {
  untested: "Untested",
  in_progress: "In progress",
  done: "Done",
  needs_work: "Needs work",
};

function StageMeter({
  label,
  value,
  total,
  color,
}: {
  label: string;
  value: number;
  total: number;
  color: string;
}) {
  // Avoid div-by-zero. When the pool is empty, show 0/0 grey.
  const pct = total > 0 ? Math.round((value / total) * 100) : 0;
  return (
    <Tooltip title={`${value}/${total} ${label.toLowerCase()}`}>
      <div style={{ minWidth: 86 }}>
        <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", marginBottom: 2 }}>
          <span style={{ fontSize: 10, fontWeight: 600, color: "#475569", textTransform: "uppercase", letterSpacing: "0.04em" }}>
            {label}
          </span>
          <span style={{ fontSize: 11, fontWeight: 600, color: total > 0 && value === total ? color : "#0f172a" }}>
            {value}/{total}
          </span>
        </div>
        <Progress
          percent={pct}
          showInfo={false}
          size="small"
          strokeColor={total > 0 && value === total ? color : "#94a3b8"}
          trailColor="#f1f5f9"
        />
      </div>
    </Tooltip>
  );
}

// Hide combos with fewer than this many pages in content_pages — they're
// not worth the team's reviewing time. Toggleable from the UI.
const MIN_PAGE_COUNT = 40;

// `path_status` lives in a separate table (`prompt_path_status`) that pre-dates
// the new review pool workflow. A row can be marked "done" there without any
// pool URL actually having been reviewed — usually from earlier prompt-routing
// work. Reconcile here: if "done" doesn't agree with the pool reality, demote
// to "untested" so the matrix isn't misleading.
function effectiveStatus(r: ReviewCombination): PathStatus {
  const raw = (r.path_status || "untested") as PathStatus;
  if (raw === "done") {
    if (r.pool_size === 0 || r.reviewed < r.pool_size) return "untested";
  }
  return raw;
}

const ALL_REGIONS: Region[] = ["us", "uk", "ca", "au"];

export default function ReviewMatrixPage() {
  const [combos, setCombos] = React.useState<ReviewCombination[]>([]);
  const [loading, setLoading] = React.useState(true);
  const [search, setSearch] = React.useState("");
  const [hideLowVolume, setHideLowVolume] = React.useState(true);
  const [regionFilter, setRegionFilter] = React.useState<Region[]>(ALL_REGIONS);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const res = await fetch(`${API_BASE}/content-api/review/paths`).then((r) => r.json());
      setCombos(res.combinations || []);
    } catch (e) {
      console.error("Failed to load review matrix", e);
      message.error("Failed to load review matrix");
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { load(); }, [load]);

  const filtered = React.useMemo(() => {
    const q = search.trim().toLowerCase();
    const regionSet = new Set(regionFilter);
    return combos.filter((c) => {
      if (!regionSet.has(c.region)) return false;
      if (hideLowVolume && c.page_count < MIN_PAGE_COUNT) return false;
      if (!q) return true;
      return c.vertical.toLowerCase().includes(q) || c.page_type.toLowerCase().includes(q);
    });
  }, [combos, search, hideLowVolume, regionFilter]);

  const hiddenLowVolumeCount = React.useMemo(
    () => combos.filter((c) => c.page_count < MIN_PAGE_COUNT).length,
    [combos],
  );

  // Roll-up stats for the header card.
  const totals = React.useMemo(() => {
    const t = combos.reduce(
      (acc, c) => {
        acc.combos += 1;
        acc.pool += c.pool_size;
        acc.catalogued += c.catalogued;
        acc.validated += c.validated;
        acc.reviewed += c.reviewed;
        if (effectiveStatus(c) === "done") acc.done += 1;
        return acc;
      },
      { combos: 0, pool: 0, catalogued: 0, validated: 0, reviewed: 0, done: 0 },
    );
    return t;
  }, [combos]);

  const columns: ColumnsType<ReviewCombination> = [
    {
      title: "Region",
      dataIndex: "region",
      key: "region",
      width: 80,
      sorter: (a, b) => a.region.localeCompare(b.region),
      render: (r: Region) => {
        const c = REGION_COLORS[r];
        return (
          <span style={{
            display: "inline-block", fontSize: 11, fontWeight: 700,
            background: c.bg, border: `1px solid ${c.border}`, color: c.color,
            borderRadius: 6, padding: "1px 8px", letterSpacing: "0.05em",
          }}>
            {REGION_LABELS[r]}
          </span>
        );
      },
    },
    {
      title: "Vertical",
      dataIndex: "vertical",
      key: "vertical",
      sorter: (a, b) => a.vertical.localeCompare(b.vertical),
      defaultSortOrder: "ascend",
      render: (v: string) => <Text strong style={{ fontSize: 13 }}>{v}</Text>,
    },
    {
      title: "Page type",
      dataIndex: "page_type",
      key: "page_type",
      sorter: (a, b) => a.page_type.localeCompare(b.page_type),
      render: (v: string) => (
        <code style={{
          fontFamily: "var(--font-geist-mono)", fontSize: 12,
          background: "#f1f5f9", border: "1px solid #e2e8f0",
          borderRadius: 4, padding: "1px 6px",
        }}>{v}</code>
      ),
    },
    {
      title: "Pool",
      key: "pool",
      width: 110,
      sorter: (a, b) => a.pool_size - b.pool_size,
      render: (_: unknown, r: ReviewCombination) => (
        <Tooltip title={`${r.pool_size} URLs in pool, ${r.page_count} pages available in content_pages`}>
          <span style={{ fontSize: 12, color: r.pool_size === 0 ? "#94a3b8" : "#0f172a", fontWeight: 600 }}>
            {r.pool_size}
            <span style={{ color: "#94a3b8", fontWeight: 400, marginLeft: 6 }}>/ {r.page_count}</span>
          </span>
        </Tooltip>
      ),
    },
    {
      title: "Catalogued",
      key: "catalogued",
      width: 130,
      sorter: (a, b) => a.catalogued - b.catalogued,
      render: (_: unknown, r: ReviewCombination) => (
        <StageMeter label="Catalogued" value={r.catalogued} total={r.pool_size} color="#16a34a" />
      ),
    },
    {
      title: "Validated",
      key: "validated",
      width: 130,
      sorter: (a, b) => a.validated - b.validated,
      render: (_: unknown, r: ReviewCombination) => (
        <StageMeter label="Validated" value={r.validated} total={r.pool_size} color="#2563eb" />
      ),
    },
    {
      title: "Reviewed",
      key: "reviewed",
      width: 130,
      sorter: (a, b) => a.reviewed - b.reviewed,
      render: (_: unknown, r: ReviewCombination) => (
        <StageMeter label="Reviewed" value={r.reviewed} total={r.pool_size} color="#9333ea" />
      ),
    },
    {
      title: "Status",
      key: "status",
      width: 130,
      sorter: (a, b) => effectiveStatus(a).localeCompare(effectiveStatus(b)),
      render: (_: unknown, r: ReviewCombination) => {
        const raw = (r.path_status || "untested") as PathStatus;
        const effective = effectiveStatus(r);
        // If the stored status is "done" but the pool isn't actually reviewed,
        // surface "Untested" instead — and explain why in the tooltip so the
        // user can see the underlying value without being misled by it.
        if (raw === "done" && effective === "untested") {
          return (
            <Tooltip
              title={
                r.pool_size === 0
                  ? `Marked "Done" in the legacy paths workflow, but the new review pool is empty. Seed the pool and review URLs before this counts as Done.`
                  : `Marked "Done" in the legacy paths workflow, but only ${r.reviewed}/${r.pool_size} pool URLs have been human-reviewed.`
              }
            >
              <Tag color="default" style={{ margin: 0, cursor: "help", borderStyle: "dashed" }}>
                Untested
              </Tag>
            </Tooltip>
          );
        }
        return <Tag color={STATUS_COLORS[effective]} style={{ margin: 0 }}>{STATUS_LABELS[effective]}</Tag>;
      },
    },
    {
      title: "",
      key: "open",
      width: 60,
      render: (_: unknown, r: ReviewCombination) => (
        <Link
          href={`/content/review/${r.region}/${encodeURIComponent(r.page_type)}/${encodeURIComponent(r.vertical)}`}
          aria-label="Open path"
          style={{ color: "#6366f1", display: "inline-flex", alignItems: "center" }}
        >
          <ArrowRightOutlined />
        </Link>
      ),
    },
  ];

  return (
    <div style={{ maxWidth: 1300, margin: "0 auto", padding: "32px 24px 64px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="review" />

      <div style={{ marginBottom: 20 }}>
        <Title level={3} style={{ margin: 0, fontSize: 22, color: "#0f172a" }}>
          Review hub
        </Title>
        <Text type="secondary" style={{ fontSize: 13 }}>
          One row per (vertical, page type). Pick a path, work through its pool of URLs:
          catalogue → validate → human review → mark done.
        </Text>
      </div>

      {/* Header roll-up */}
      <Card size="small" style={{ marginBottom: 16, borderColor: "#e2e8f0" }} styles={{ body: { padding: "12px 16px" } }}>
        <Space size={24} wrap>
          <Stat label="Paths" value={totals.combos} />
          <Stat label="Pool URLs" value={totals.pool} color="#0f172a" />
          <Stat label="Catalogued" value={totals.catalogued} color="#16a34a" />
          <Stat label="Validated" value={totals.validated} color="#2563eb" />
          <Stat label="Reviewed" value={totals.reviewed} color="#9333ea" />
          <Stat label="Done paths" value={totals.done} color="#16a34a" />
        </Space>
      </Card>

      <Card size="small" style={{ borderColor: "#e2e8f0" }} styles={{ body: { padding: 0 } }}>
        <div style={{
          padding: "10px 16px", borderBottom: "1px solid #f1f5f9",
          display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap",
        }}>
          <Input
            prefix={<SearchOutlined style={{ color: "#94a3b8" }} />}
            placeholder="Filter by vertical or page type…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            allowClear
            style={{ maxWidth: 320 }}
          />
          {/* Region filter chips — click to toggle each region in/out. */}
          <Space size={4}>
            {ALL_REGIONS.map((r) => {
              const active = regionFilter.includes(r);
              const c = REGION_COLORS[r];
              return (
                <button
                  key={r}
                  type="button"
                  onClick={() => {
                    setRegionFilter((cur) =>
                      cur.includes(r) ? cur.filter((x) => x !== r) : [...cur, r],
                    );
                  }}
                  style={{
                    fontSize: 11, fontWeight: 700, letterSpacing: "0.05em",
                    background: active ? c.bg : "#fff",
                    color: active ? c.color : "#94a3b8",
                    border: `1px solid ${active ? c.border : "#e2e8f0"}`,
                    borderRadius: 6, padding: "3px 10px",
                    cursor: "pointer",
                    opacity: active ? 1 : 0.55,
                  }}
                >
                  {REGION_LABELS[r]}
                </button>
              );
            })}
          </Space>
          <Tooltip
            title={`Hide combos with fewer than ${MIN_PAGE_COUNT} pages in content_pages — they're not worth reviewing.`}
          >
            <Space size={6}>
              <Switch
                size="small"
                checked={hideLowVolume}
                onChange={setHideLowVolume}
              />
              <Text style={{ fontSize: 12, color: "#475569" }}>
                Hide &lt; {MIN_PAGE_COUNT} pages
              </Text>
              {hideLowVolume && hiddenLowVolumeCount > 0 && (
                <Tag style={{ margin: 0, fontSize: 10 }}>
                  {hiddenLowVolumeCount} hidden
                </Tag>
              )}
            </Space>
          </Tooltip>
          <Button
            size="small"
            icon={<ReloadOutlined />}
            onClick={load}
            loading={loading}
            style={{ marginLeft: "auto" }}
          >
            Refresh
          </Button>
        </div>
        <Table<ReviewCombination>
          rowKey={(r) => `${r.region}::${r.vertical}::${r.page_type}`}
          dataSource={filtered}
          columns={columns}
          loading={loading}
          size="small"
          pagination={{ pageSize: 30, showSizeChanger: false }}
          rowClassName={(r) => (r.path_status === "done" ? "review-done-row" : "")}
        />
      </Card>

      <style jsx global>{`
        .review-done-row td {
          background: #f0fdf4 !important;
        }
      `}</style>
    </div>
  );
}

function Stat({ label, value, color = "#0f172a" }: { label: string; value: number; color?: string }) {
  return (
    <div>
      <div style={{ fontSize: 10, color: "#94a3b8", textTransform: "uppercase", letterSpacing: "0.04em", fontWeight: 600 }}>
        {label}
      </div>
      <div style={{ fontSize: 22, fontWeight: 700, color, lineHeight: 1.1, marginTop: 2 }}>
        {value}
      </div>
    </div>
  );
}
