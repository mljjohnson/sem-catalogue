"use client";

import React, { Suspense } from "react";
import axios from "axios";
import {
  Table, Button, Space, Tag, Tooltip, Drawer, Spin, Empty, App, Segmented,
  Input, Typography, Popconfirm, Select, Modal, Badge,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ReloadOutlined, StopOutlined, CheckCircleOutlined, ExportOutlined,
  SettingOutlined, DeleteOutlined, SearchOutlined, FilterOutlined,
} from "@ant-design/icons";
import { getInvBase, urlLabel } from "../shared";

const { Text } = Typography;

type Region = "us" | "uk" | "ca" | "au" | "all";
type Show = "active" | "all" | "excluded";

type Bucket = { value: string; total: number; excluded: number; active: number };
type Overview = {
  region: string;
  totals: { pages: number; excluded: number; active: number };
  by_page_type: Bucket[];
  by_status: Bucket[];
  by_vertical: Bucket[];
  n_rules: number;
};

type InvPage = {
  page_id: string;
  url: string;
  vertical: string | null;
  page_type: string | null;
  primary_category: string | null;
  status_code: number | null;
  status_label: string;
  page_status: string | null;
  sessions: number | null;
  excluded: boolean;
  excluded_source: "manual" | "rule" | "status" | null;
  excluded_reason: string | null;
};

type PagesResponse = { total: number; limit: number; offset: number; pages: InvPage[] };

type Rule = {
  id: number;
  field: string;
  value: string;
  reason: string | null;
  created_at: string | null;
  created_by: string | null;
  matched_pages: number | null;
};

const RULE_FIELDS = ["url", "page_type", "vertical", "primary_category", "status_code"];

// Per-field hint shown under the value input when creating a rule.
const FIELD_HINT: Record<string, string> = {
  url: "Matches any URL containing this text, e.g. /calculator/ blocks every calculator page.",
  page_type: "Exact match, e.g. Calculator.",
  vertical: "Exact match, e.g. mortgages.",
  primary_category: "Exact match.",
  status_code: "Numeric HTTP code, e.g. 301.",
};

function InventoryInner() {
  const { message } = App.useApp();
  const [region, setRegion] = React.useState<Region>("us");
  const [overview, setOverview] = React.useState<Overview | null>(null);
  const [data, setData] = React.useState<PagesResponse | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [busy, setBusy] = React.useState<string | null>(null);

  // filters
  const [vertical, setVertical] = React.useState<string | null>(null);
  const [pageType, setPageType] = React.useState<string | null>(null);
  const [search, setSearch] = React.useState("");
  const [show, setShow] = React.useState<Show>("active");
  const [page, setPage] = React.useState(1);
  const PAGE_SIZE = 50;

  const [selected, setSelected] = React.useState<React.Key[]>([]);
  const [rulesOpen, setRulesOpen] = React.useState(false);

  const loadOverview = React.useCallback(async (rg: Region) => {
    try {
      const r = await axios.get(`${getInvBase()}/overview`, { params: { region: rg } });
      setOverview(r.data);
    } catch { setOverview(null); }
  }, []);

  const loadPages = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getInvBase()}/pages`, {
        params: {
          region,
          vertical: vertical ?? undefined,
          page_type: pageType ?? undefined,
          search: search.trim() || undefined,
          show,
          limit: PAGE_SIZE,
          offset: (page - 1) * PAGE_SIZE,
        },
      });
      setData(r.data);
    } catch {
      message.error("Failed to load pages");
    } finally {
      setLoading(false);
    }
  }, [region, vertical, pageType, search, show, page]);

  React.useEffect(() => { loadOverview(region); }, [region, loadOverview]);
  React.useEffect(() => { loadPages(); }, [loadPages]);

  // Reset filters/page on region change.
  React.useEffect(() => { setVertical(null); setPageType(null); setPage(1); setSelected([]); }, [region]);
  // Any filter change returns to page 1.
  React.useEffect(() => { setPage(1); }, [vertical, pageType, search, show]);

  const refresh = React.useCallback(() => {
    loadOverview(region);
    loadPages();
  }, [region, loadOverview, loadPages]);

  const pages = data?.pages || [];
  const selUrls = pages.filter((p) => selected.includes(p.page_id)).map((p) => p.url);

  const runAction = async (key: string, fn: () => Promise<void>) => {
    setBusy(key);
    try { await fn(); } finally { setBusy(null); }
  };

  const blockSelected = () => runAction("block", async () => {
    if (!selUrls.length) return;
    const r = await axios.post(`${getInvBase()}/block`, { urls: selUrls, reason: "manually blocked" });
    message.success(`Blocked ${r.data.blocked} URL(s)`);
    setSelected([]);
    refresh();
  });

  const unblockSelected = () => runAction("unblock", async () => {
    if (!selUrls.length) return;
    const r = await axios.post(`${getInvBase()}/unblock`, { urls: selUrls });
    message.success(`Unblocked ${r.data.unblocked} URL(s)`);
    setSelected([]);
    refresh();
  });

  const blockOne = (p: InvPage) => runAction(`block-${p.page_id}`, async () => {
    await axios.post(`${getInvBase()}/block`, { page_ids: [p.page_id], reason: "manually blocked" });
    message.success("Blocked");
    refresh();
  });
  const unblockOne = (p: InvPage) => runAction(`unblock-${p.page_id}`, async () => {
    await axios.post(`${getInvBase()}/unblock`, { page_ids: [p.page_id] });
    message.success("Unblocked");
    refresh();
  });

  const columns: ColumnsType<InvPage> = [
    {
      title: "URL", dataIndex: "url", key: "url",
      render: (url: string, r: InvPage) => (
        <Space size={8}>
          <Text style={{ fontSize: 13, color: r.excluded ? "#94a3b8" : "#1e293b", textDecoration: r.excluded ? "line-through" : "none" }}>
            {urlLabel(url)}
          </Text>
          <Tooltip title="Open live page">
            <a href={url} target="_blank" rel="noreferrer" style={{ color: "#cbd5e1" }}><ExportOutlined /></a>
          </Tooltip>
        </Space>
      ),
    },
    { title: "Vertical", dataIndex: "vertical", key: "vertical", width: 130,
      render: (v: string | null) => <Text style={{ fontSize: 12 }}>{v || "—"}</Text> },
    { title: "Page type", dataIndex: "page_type", key: "page_type", width: 150,
      render: (v: string | null) => v ? <Tag>{v}</Tag> : <Text type="secondary">—</Text> },
    { title: "Status", dataIndex: "status_label", key: "status", width: 120,
      render: (v: string) => <Text style={{ fontSize: 12 }}>{v}</Text> },
    { title: "Sessions", dataIndex: "sessions", key: "sessions", width: 90, align: "right",
      render: (n: number | null) => <Text style={{ fontSize: 12 }}>{n ?? "—"}</Text> },
    {
      title: "Excluded", key: "excluded", width: 150,
      render: (_: unknown, r: InvPage) => {
        if (!r.excluded) return <Text type="secondary" style={{ fontSize: 12 }}>—</Text>;
        const meta: Record<string, { color: string; label: string }> = {
          rule: { color: "purple", label: "rule" },
          status: { color: "orange", label: "auto" },
          manual: { color: "red", label: "blocked" },
        };
        const m = meta[r.excluded_source || "manual"] || meta.manual;
        return (
          <Tooltip title={r.excluded_reason || ""}>
            <Tag color={m.color}>{m.label}</Tag>
          </Tooltip>
        );
      },
    },
    {
      title: "", key: "action", width: 110, align: "right",
      render: (_: unknown, r: InvPage) => {
        // Rule-excluded pages can't be un-blocked one-by-one — remove the rule instead.
        if (r.excluded && r.excluded_source === "rule") {
          return <Tooltip title="Excluded by a rule — manage it in Rules"><Text type="secondary" style={{ fontSize: 11 }}>via rule</Text></Tooltip>;
        }
        // Dead/redirect statuses are auto-excluded and not individually overridable.
        if (r.excluded && r.excluded_source === "status") {
          return <Tooltip title={r.excluded_reason || "Auto-skipped by crawl status"}><Text type="secondary" style={{ fontSize: 11 }}>auto (status)</Text></Tooltip>;
        }
        return r.excluded ? (
          <Button size="small" icon={<CheckCircleOutlined />} loading={busy === `unblock-${r.page_id}`} onClick={() => unblockOne(r)}>Unblock</Button>
        ) : (
          <Button size="small" danger icon={<StopOutlined />} loading={busy === `block-${r.page_id}`} onClick={() => blockOne(r)}>Block</Button>
        );
      },
    },
  ];

  return (
    <div>
      <div style={{ display: "flex", alignItems: "flex-end", justifyContent: "space-between", gap: 16, flexWrap: "wrap", marginBottom: 18 }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 24, fontWeight: 800, color: "#1e1b4b" }}>URL inventory</h1>
          <p style={{ margin: "4px 0 0", color: "#64748b", fontSize: 13 }}>
            Review the full URL list and prune it — block pages you don&apos;t want catalogued, one at a time or by a rule over a whole bucket.
          </p>
        </div>
        {overview && (
          <div style={{ display: "flex", gap: 22, alignItems: "center" }}>
            <Summary n={overview.totals.pages} label="urls" />
            <Summary n={overview.totals.active} label="active" color="#15803d" />
            <Summary n={overview.totals.excluded} label="blocked" color="#b91c1c" />
          </div>
        )}
      </div>

      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 16, flexWrap: "wrap" }}>
        <Segmented
          value={region}
          onChange={(v) => setRegion(v as Region)}
          options={[
            { label: "US", value: "us" }, { label: "UK", value: "uk" },
            { label: "CA", value: "ca" }, { label: "AU", value: "au" },
            { label: "All", value: "all" },
          ]}
        />
        <Button icon={<SettingOutlined />} onClick={() => setRulesOpen(true)}>
          Rules{overview?.n_rules ? ` (${overview.n_rules})` : ""}
        </Button>
        <Button icon={<ReloadOutlined />} onClick={refresh}>Refresh</Button>
      </div>

      {/* Overview buckets */}
      {overview && (
        <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(280px, 1fr))", gap: 14, marginBottom: 20 }}>
          <BucketCard
            title="By page type" buckets={overview.by_page_type}
            activeValue={pageType}
            onPick={(v) => setPageType((cur) => cur === v ? null : v)}
          />
          <BucketCard
            title="By vertical" buckets={overview.by_vertical}
            activeValue={vertical}
            onPick={(v) => setVertical((cur) => cur === v ? null : v)}
          />
          <BucketCard title="By status" buckets={overview.by_status} />
        </div>
      )}

      {/* Toolbar */}
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 12, gap: 12, flexWrap: "wrap" }}>
        <Space wrap>
          <Popconfirm
            title={`Block ${selUrls.length} URL(s)?`}
            description="They'll be hidden from the workspace and skipped by cataloguing + heal. Reversible."
            onConfirm={blockSelected} okText="Block" disabled={!selUrls.length}
          >
            <Button danger icon={<StopOutlined />} disabled={!selUrls.length} loading={busy === "block"}>
              Block{selUrls.length ? ` (${selUrls.length})` : ""}
            </Button>
          </Popconfirm>
          <Button icon={<CheckCircleOutlined />} disabled={!selUrls.length} loading={busy === "unblock"} onClick={unblockSelected}>
            Unblock{selUrls.length ? ` (${selUrls.length})` : ""}
          </Button>
          {(vertical || pageType) && (
            <Button type="link" icon={<FilterOutlined />} onClick={() => { setVertical(null); setPageType(null); }}>
              Clear filters
            </Button>
          )}
        </Space>
        <Space>
          <Segmented
            value={show}
            onChange={(v) => setShow(v as Show)}
            options={[
              { label: "Active", value: "active" },
              { label: "Blocked", value: "excluded" },
              { label: "All", value: "all" },
            ]}
          />
          <Input
            allowClear prefix={<SearchOutlined />} placeholder="Search URL"
            value={search} onChange={(e) => setSearch(e.target.value)} style={{ width: 240 }}
          />
        </Space>
      </div>

      <Table
        dataSource={pages}
        rowKey="page_id"
        columns={columns}
        size="small"
        loading={loading}
        rowSelection={{ selectedRowKeys: selected, onChange: setSelected, preserveSelectedRowKeys: true }}
        pagination={{
          current: page,
          pageSize: PAGE_SIZE,
          total: data?.total || 0,
          showSizeChanger: false,
          onChange: setPage,
          showTotal: (t) => `${t} URL${t === 1 ? "" : "s"}`,
        }}
        locale={{ emptyText: <Empty description="No URLs match" /> }}
        style={{ background: "#fff", borderRadius: 12, overflow: "hidden", border: "1px solid #e8ebf2" }}
      />

      <RulesDrawer open={rulesOpen} onClose={() => setRulesOpen(false)} onChanged={refresh} />
    </div>
  );
}

function Summary({ n, label, color }: { n: number; label: string; color?: string }) {
  return (
    <div style={{ textAlign: "center" }}>
      <div style={{ fontSize: 22, fontWeight: 800, color: color || "#1e1b4b" }}>{n}</div>
      <div style={{ fontSize: 11, color: "#94a3b8", textTransform: "uppercase", letterSpacing: 0.4 }}>{label}</div>
    </div>
  );
}

function BucketCard({
  title, buckets, activeValue, onPick,
}: {
  title: string;
  buckets: Bucket[];
  activeValue?: string | null;
  onPick?: (value: string) => void;
}) {
  const clickable = !!onPick;
  return (
    <div style={{ background: "#fff", border: "1px solid #e8ebf2", borderRadius: 14, padding: 16 }}>
      <div style={{ fontSize: 13, fontWeight: 700, color: "#1e1b4b", marginBottom: 10 }}>{title}</div>
      <Space direction="vertical" size={4} style={{ width: "100%" }}>
        {buckets.length === 0 && <Text type="secondary" style={{ fontSize: 12 }}>None</Text>}
        {buckets.slice(0, 12).map((b) => {
          const active = activeValue === b.value;
          const pickable = clickable && b.value !== "—";
          return (
            <div
              key={b.value}
              onClick={() => pickable && onPick!(b.value)}
              style={{
                display: "flex", alignItems: "center", justifyContent: "space-between",
                fontSize: 12, padding: "3px 8px", borderRadius: 8,
                cursor: pickable ? "pointer" : "default",
                background: active ? "#eef2ff" : "transparent",
                border: active ? "1px solid #c7d2fe" : "1px solid transparent",
              }}
            >
              <Text style={{ fontSize: 12, color: active ? "#4338ca" : "#334155", maxWidth: 150, fontWeight: active ? 600 : 400 }} ellipsis={{ tooltip: b.value }}>
                {b.value}
              </Text>
              <Space size={6}>
                <Tooltip title="Active (will be catalogued)">
                  <span style={{ fontSize: 12, color: "#15803d", fontWeight: 600 }}>{b.active}</span>
                </Tooltip>
                {b.excluded > 0 && (
                  <Tooltip title="Blocked">
                    <span style={{ fontSize: 12, color: "#b91c1c" }}>−{b.excluded}</span>
                  </Tooltip>
                )}
                <Text type="secondary" style={{ fontSize: 11 }}>/ {b.total}</Text>
              </Space>
            </div>
          );
        })}
      </Space>
    </div>
  );
}

function RulesDrawer({ open, onClose, onChanged }: { open: boolean; onClose: () => void; onChanged: () => void }) {
  const { message } = App.useApp();
  const [rules, setRules] = React.useState<Rule[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [busy, setBusy] = React.useState<string | null>(null);
  const [addOpen, setAddOpen] = React.useState(false);
  const [field, setField] = React.useState<string | undefined>(undefined);
  const [value, setValue] = React.useState("");
  const [reason, setReason] = React.useState("");

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const r = await axios.get(`${getInvBase()}/rules`);
      setRules(r.data.rules || []);
    } catch {
      message.error("Failed to load rules");
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { if (open) load(); }, [open, load]);

  const resetForm = () => { setField(undefined); setValue(""); setReason(""); };

  const create = async () => {
    if (!field) { message.warning("Pick a field"); return; }
    if (!value.trim()) { message.warning("Enter a value"); return; }
    setBusy("create");
    try {
      const r = await axios.post(`${getInvBase()}/rules`, { field, value: value.trim(), reason: reason.trim() || undefined });
      message.success(r.data.created ? "Rule created" : "Rule already existed");
      setAddOpen(false);
      resetForm();
      await load();
      onChanged();
    } catch {
      message.error("Failed to create rule");
    } finally {
      setBusy(null);
    }
  };

  const remove = (id: number) => async () => {
    setBusy(`del-${id}`);
    try {
      await axios.delete(`${getInvBase()}/rules/${id}`);
      message.success("Rule deleted");
      await load();
      onChanged();
    } catch {
      message.error("Failed to delete rule");
    } finally {
      setBusy(null);
    }
  };

  const columns: ColumnsType<Rule> = [
    { title: "Field", dataIndex: "field", key: "field", width: 130, render: (v: string) => <Tag>{v}</Tag> },
    { title: "Value", dataIndex: "value", key: "value", render: (v: string) => <Text code>{v}</Text> },
    { title: "Matches", dataIndex: "matched_pages", key: "matched", width: 90, align: "right",
      render: (n: number | null) => <Badge count={n ?? 0} showZero overflowCount={99999} color="#7c3aed" /> },
    { title: "Reason", dataIndex: "reason", key: "reason", render: (v: string | null) => <Text type="secondary" style={{ fontSize: 12 }}>{v || "—"}</Text> },
    { title: "", key: "del", width: 60, align: "right",
      render: (_: unknown, r: Rule) => (
        <Popconfirm title="Delete this rule?" description="Pages matched only by this rule become active again." onConfirm={remove(r.id)} okText="Delete">
          <Button size="small" type="text" danger icon={<DeleteOutlined />} loading={busy === `del-${r.id}`} />
        </Popconfirm>
      ) },
  ];

  return (
    <Drawer
      open={open}
      onClose={onClose}
      width={680}
      title="Exclusion rules"
      extra={<Button type="primary" onClick={() => setAddOpen(true)}>New rule</Button>}
    >
      <p style={{ color: "#64748b", fontSize: 13, marginTop: 0 }}>
        A rule blocks every page in a whole bucket (e.g. every <Text code>page_type = Calculator</Text> page).
        Rules apply dynamically — newly synced URLs that match are auto-blocked, no backfill needed.
      </p>
      {loading ? (
        <div style={{ textAlign: "center", padding: 40 }}><Spin /></div>
      ) : (
        <Table
          dataSource={rules}
          rowKey="id"
          columns={columns}
          size="small"
          pagination={false}
          locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No rules yet" /> }}
        />
      )}

      <Modal
        open={addOpen}
        title="New exclusion rule"
        onCancel={() => { setAddOpen(false); resetForm(); }}
        onOk={create}
        okText="Create"
        confirmLoading={busy === "create"}
      >
        <Space direction="vertical" size={14} style={{ width: "100%", marginTop: 12 }}>
          <div>
            <Label>Field</Label>
            <Select
              value={field} onChange={setField} style={{ width: "100%" }}
              options={RULE_FIELDS.map((f) => ({ label: f, value: f }))}
              placeholder="page_type, vertical, …"
            />
          </div>
          <div>
            <Label>Value</Label>
            <Input
              value={value} onChange={(e) => setValue(e.target.value)}
              placeholder={field === "url" ? "e.g. /calculator/" : "e.g. Calculator"}
            />
            <Text type="secondary" style={{ fontSize: 11 }}>
              {field ? FIELD_HINT[field] : "Pick a field first."}
            </Text>
          </div>
          <div>
            <Label>Reason (optional)</Label>
            <Input value={reason} onChange={(e) => setReason(e.target.value)} placeholder="Why are we blocking these?" />
          </div>
        </Space>
      </Modal>
    </Drawer>
  );
}

function Label({ children }: { children: React.ReactNode }) {
  return <div style={{ fontSize: 12, fontWeight: 600, color: "#475569", marginBottom: 4 }}>{children}</div>;
}

export default function InventoryPage() {
  return (
    <Suspense fallback={<div style={{ textAlign: "center", padding: 80 }}><Spin /></div>}>
      <InventoryInner />
    </Suspense>
  );
}
