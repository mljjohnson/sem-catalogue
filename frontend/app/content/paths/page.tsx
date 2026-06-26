"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { Card, Typography, Table, Tag, Space, Button, Tooltip, Input, message } from "antd";
import type { ColumnsType } from "antd/es/table";
import { ArrowRightOutlined, SearchOutlined } from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

type PathStatus = "untested" | "in_progress" | "done" | "needs_work";

type Combination = {
  vertical: string;
  page_type: string;
  page_count: number;
};

type StatusRow = {
  vertical: string;
  page_type: string;
  status: PathStatus;
  notes: string | null;
  last_tested_at: string | null;
  last_tested_by: string | null;
  updated_at: string | null;
};

type MatrixRow = {
  vertical: string;
  page_type: string;
  page_count: number;
  status: PathStatus;
  notes: string | null;
  last_tested_at: string | null;
  has_extract_addendum: boolean;
  has_validate_addendum: boolean;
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

export default function PathsMatrixPage() {
  const [combinations, setCombinations] = React.useState<Combination[]>([]);
  const [statuses, setStatuses] = React.useState<StatusRow[]>([]);
  const [extractAddenda, setExtractAddenda] = React.useState<Array<[string, string]>>([]);
  const [validateAddenda, setValidateAddenda] = React.useState<Array<[string, string]>>([]);
  const [loading, setLoading] = React.useState(true);
  const [search, setSearch] = React.useState("");

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const [combRes, statusRes] = await Promise.all([
        fetch(`${API_BASE}/content-api/paths/known`).then((r) => r.json()),
        fetch(`${API_BASE}/content-api/prompts/path-status`).then((r) => r.json()),
      ]);
      setCombinations(combRes.combinations || []);
      setStatuses(statusRes.statuses || []);
      setExtractAddenda(statusRes.extract_addendum_paths || []);
      setValidateAddenda(statusRes.validate_addendum_paths || []);
    } catch (e) {
      console.error("Failed to load paths matrix", e);
      message.error("Failed to load paths");
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => {
    load();
  }, [load]);

  // Combine combinations + statuses into a single matrix. Combinations are the
  // ground truth (what page types actually exist); statuses are the optional
  // status flags we've attached. A combination with no status row is "untested".
  const rows: MatrixRow[] = React.useMemo(() => {
    return combinations.map((c) => {
      const s = statuses.find(
        (s) => s.vertical === c.vertical && s.page_type === c.page_type,
      );
      return {
        vertical: c.vertical,
        page_type: c.page_type,
        page_count: c.page_count,
        status: (s?.status as PathStatus) || "untested",
        notes: s?.notes || null,
        last_tested_at: s?.last_tested_at || null,
        has_extract_addendum: extractAddenda.some(
          ([pt, v]) => pt === c.page_type && v === c.vertical,
        ),
        has_validate_addendum: validateAddenda.some(
          ([pt, v]) => pt === c.page_type && v === c.vertical,
        ),
      };
    });
  }, [combinations, statuses, extractAddenda, validateAddenda]);

  const filtered = React.useMemo(() => {
    if (!search.trim()) return rows;
    const q = search.toLowerCase();
    return rows.filter(
      (r) =>
        r.vertical.toLowerCase().includes(q) ||
        r.page_type.toLowerCase().includes(q) ||
        (r.notes || "").toLowerCase().includes(q),
    );
  }, [rows, search]);

  // Summary counts for the top of the page
  const summary = React.useMemo(() => {
    const counts: Record<PathStatus, number> = {
      untested: 0,
      in_progress: 0,
      done: 0,
      needs_work: 0,
    };
    rows.forEach((r) => {
      counts[r.status]++;
    });
    return counts;
  }, [rows]);

  const columns: ColumnsType<MatrixRow> = [
    {
      title: "Vertical",
      dataIndex: "vertical",
      key: "vertical",
      sorter: (a, b) => a.vertical.localeCompare(b.vertical),
      defaultSortOrder: "ascend",
    },
    {
      title: "Page type",
      dataIndex: "page_type",
      key: "page_type",
      sorter: (a, b) => a.page_type.localeCompare(b.page_type),
    },
    {
      title: "Pages",
      dataIndex: "page_count",
      key: "page_count",
      width: 80,
      align: "right",
      sorter: (a, b) => a.page_count - b.page_count,
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      width: 140,
      sorter: (a, b) => a.status.localeCompare(b.status),
      render: (s: PathStatus) => (
        <Tag color={STATUS_COLORS[s]}>{STATUS_LABELS[s]}</Tag>
      ),
    },
    {
      title: "Addendum",
      key: "addendum",
      width: 150,
      render: (_, r) => (
        <Space size={4}>
          <Tag color={r.has_extract_addendum ? "purple" : "default"}>
            Extract {r.has_extract_addendum ? "✓" : "—"}
          </Tag>
          <Tag color={r.has_validate_addendum ? "purple" : "default"}>
            Validate {r.has_validate_addendum ? "✓" : "—"}
          </Tag>
        </Space>
      ),
    },
    {
      title: "Last tested",
      dataIndex: "last_tested_at",
      key: "last_tested_at",
      width: 140,
      sorter: (a, b) => {
        const ax = a.last_tested_at ? new Date(a.last_tested_at).valueOf() : 0;
        const bx = b.last_tested_at ? new Date(b.last_tested_at).valueOf() : 0;
        return ax - bx;
      },
      render: (d: string | null) => {
        if (!d) return <Text type="secondary">—</Text>;
        const dt = new Date(d);
        if (isNaN(dt.getTime())) return <Text type="secondary">—</Text>;
        return <Text style={{ fontSize: 12 }}>{dt.toLocaleDateString()}</Text>;
      },
    },
    {
      title: "Notes",
      dataIndex: "notes",
      key: "notes",
      ellipsis: true,
      render: (n: string | null) =>
        n ? <Tooltip title={n}><Text style={{ fontSize: 12 }}>{n}</Text></Tooltip> : <Text type="secondary">—</Text>,
    },
    {
      title: "",
      key: "go",
      width: 80,
      align: "right",
      render: (_, r) => (
        <Link
          href={`/content/batch?vertical=${encodeURIComponent(r.vertical)}&page_type=${encodeURIComponent(r.page_type)}`}
        >
          <Button size="small" type="link" icon={<ArrowRightOutlined />}>
            Test
          </Button>
        </Link>
      ),
    },
  ];

  return (
    <div style={{ maxWidth: 1400, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="batch" />

      <Title level={3} style={{ margin: 0 }}>Path testing matrix</Title>
      <Text type="secondary">
        Each (vertical, page type) combination known to the catalogue, with its testing status
        and whether a custom prompt addendum exists for it. Click "Test" to drop into the batch
        validate page with that path pre-selected.
      </Text>
      <div className="title-accent" style={{ marginTop: 8, marginBottom: 24 }} />

      <Card size="small" style={{ marginBottom: 12 }} styles={{ body: { padding: "10px 14px" } }}>
        <Space wrap size={12}>
          <Tag>{rows.length} total paths</Tag>
          <Tag color="default">{summary.untested} untested</Tag>
          <Tag color="blue">{summary.in_progress} in progress</Tag>
          <Tag color="green">{summary.done} done</Tag>
          <Tag color="red">{summary.needs_work} needs work</Tag>
        </Space>
      </Card>

      <Card size="small" styles={{ body: { padding: "12px 16px" } }}>
        <Input
          placeholder="Search vertical, page type, or notes"
          prefix={<SearchOutlined />}
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          allowClear
          style={{ marginBottom: 12, maxWidth: 360 }}
        />
        <Table<MatrixRow>
          rowKey={(r) => `${r.vertical}|${r.page_type}`}
          size="small"
          loading={loading}
          dataSource={filtered}
          columns={columns}
          pagination={{ pageSize: 50, showSizeChanger: true, size: "small" }}
        />
      </Card>
    </div>
  );
}
