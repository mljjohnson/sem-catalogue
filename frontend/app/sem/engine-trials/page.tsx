"use client";

import "@ant-design/v5-patch-for-react-19";
import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Checkbox,
  Input,
  InputNumber,
  Modal,
  Radio,
  Select,
  Space,
  Spin,
  Statistic,
  Table,
  Tag,
  Typography,
  message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import { ArrowLeftOutlined, ExperimentOutlined, ReloadOutlined } from "@ant-design/icons";
import Link from "next/link";
import axios from "axios";
import { getApiBase } from "@/src/lib/api";

const API_BASE = getApiBase();

const { Text } = Typography;

interface TrialMetrics {
  listing_precision: number | null;
  listing_recall: number | null;
  listing_f1: number | null;
  brand_f1: number | null;
  product_f1: number | null;
  position_agreement: number | null;
  affiliate_agreement: number | null;
  promotion_agreement: number | null;
  page_type_match: boolean;
  has_promotions_match: boolean;
}

interface TrialRow {
  id: number;
  created_at: string | null;
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  template_type: string | null;
  status: string;
  error: string | null;
  score: number | null;
  verdict: string | null;
  verdict_by: string | null;
  llm_extract_id: number | null;
  llm_extract_created_at: string | null;
  det_listing_count: number | null;
  llm_listing_count: number | null;
  matched_count: number | null;
  metrics: TrialMetrics | null;
}

interface TrialsSummary {
  total: number;
  status_counts: Record<string, number>;
  verdict_counts: Record<string, number>;
  avg_score: number | null;
  reviewed: number;
  det_ok_rate: number | null;
}

interface TrialsResponse {
  total: number;
  limit: number;
  offset: number;
  items: TrialRow[];
  summary: TrialsSummary;
  verticals: string[];
}

interface TrialDetail extends TrialRow {
  det_data: any;
  llm_data: any;
  comparison: any;
  verdict_notes: string | null;
}

const VERDICT_META: Record<string, { label: string; color: string }> = {
  det_ok: { label: "Deterministic OK", color: "green" },
  det_wrong: { label: "Deterministic wrong", color: "red" },
  llm_wrong: { label: "LLM wrong", color: "orange" },
  both_wrong: { label: "Both wrong", color: "volcano" },
  unsure: { label: "Unsure", color: "default" },
};

function scoreColor(score: number | null | undefined): string {
  if (score == null) return "default";
  if (score >= 0.9) return "green";
  if (score >= 0.75) return "gold";
  return "red";
}

function pct(v: number | null | undefined): string {
  return v == null ? "—" : `${Math.round(v * 100)}%`;
}

function pathOf(url: string): string {
  try {
    return new URL(url).pathname;
  } catch {
    return url;
  }
}

const matchTag = (ok: boolean | undefined) =>
  ok === undefined ? <Tag>n/a</Tag> : ok ? <Tag color="green">match</Tag> : <Tag color="red">diff</Tag>;

export default function EngineTrialsPage() {
  const [loading, setLoading] = useState(true);
  const [data, setData] = useState<TrialsResponse | null>(null);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(50);
  const [verticalFilter, setVerticalFilter] = useState<string | undefined>(undefined);
  const [statusFilter, setStatusFilter] = useState<string | undefined>(undefined);
  const [verdictFilter, setVerdictFilter] = useState<string | undefined>(undefined);

  // Run controls
  const [perVertical, setPerVertical] = useState<number>(3);
  const [forceLive, setForceLive] = useState(false);
  const [running, setRunning] = useState(false);
  const [pastedUrls, setPastedUrls] = useState("");

  // Detail modal
  const [detailId, setDetailId] = useState<number | null>(null);
  const [detail, setDetail] = useState<TrialDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [verdict, setVerdict] = useState<string | null>(null);
  const [verdictNotes, setVerdictNotes] = useState("");
  const [savingVerdict, setSavingVerdict] = useState(false);

  const fetchTrials = useCallback(
    async (silent = false) => {
      if (!silent) setLoading(true);
      try {
        const params: any = { limit: pageSize, offset: (page - 1) * pageSize };
        if (verticalFilter) params.vertical = verticalFilter;
        if (statusFilter) params.status = statusFilter;
        if (verdictFilter) params.verdict = verdictFilter;
        const res = await axios.get<TrialsResponse>(`${getApiBase()}/ai/trials`, { params });
        setData(res.data);
      } catch (e) {
        console.error("Failed to fetch trials:", e);
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [page, pageSize, verticalFilter, statusFilter, verdictFilter]
  );

  useEffect(() => {
    fetchTrials();
  }, [fetchTrials]);

  // Poll while any visible trial is pending
  const hasPending = useMemo(
    () => (data?.items || []).some((t) => t.status === "pending"),
    [data]
  );
  useEffect(() => {
    if (!hasPending) return;
    const iv = setInterval(() => fetchTrials(true), 4000);
    return () => clearInterval(iv);
  }, [hasPending, fetchTrials]);

  const runSample = async () => {
    setRunning(true);
    try {
      const sample = await axios.get(`${getApiBase()}/ai/trials/sample`, {
        params: { per_vertical: perVertical },
      });
      const pageIds: string[] = (sample.data.items || []).map((i: any) => i.page_id);
      if (!pageIds.length) {
        message.warning("No untrialled catalogued pages found to sample.");
        return;
      }
      const res = await axios.post(`${getApiBase()}/ai/trials/run`, {
        page_ids: pageIds,
        force_live: forceLive,
      });
      message.success(`Started ${res.data.total} trial(s).`);
      setPage(1);
      fetchTrials();
    } catch (e: any) {
      message.error(`Failed to start sample run: ${e?.message || e}`);
    } finally {
      setRunning(false);
    }
  };

  const runUrls = async () => {
    const urls = pastedUrls
      .split(/\s+/)
      .map((u) => u.trim())
      .filter(Boolean);
    if (!urls.length) {
      message.warning("Paste one or more URLs first.");
      return;
    }
    setRunning(true);
    try {
      const res = await axios.post(`${getApiBase()}/ai/trials/run`, {
        urls,
        force_live: forceLive,
      });
      const errs = res.data.errors || [];
      message.success(`Started ${res.data.total} trial(s).`);
      if (errs.length) {
        message.warning(`${errs.length} URL(s) not found in inventory — skipped.`);
      }
      setPastedUrls("");
      setPage(1);
      fetchTrials();
    } catch (e: any) {
      message.error(`Failed to start run: ${e?.message || e}`);
    } finally {
      setRunning(false);
    }
  };

  const openDetail = async (id: number) => {
    setDetailId(id);
    setDetail(null);
    setDetailLoading(true);
    try {
      const res = await axios.get<TrialDetail>(`${getApiBase()}/ai/trials/${id}`);
      setDetail(res.data);
      setVerdict(res.data.verdict);
      setVerdictNotes(res.data.verdict_notes || "");
    } catch (e) {
      console.error("Failed to fetch trial detail:", e);
      message.error("Failed to load trial detail");
    } finally {
      setDetailLoading(false);
    }
  };

  const saveVerdict = async () => {
    if (detailId == null) return;
    setSavingVerdict(true);
    try {
      await axios.post(`${getApiBase()}/ai/trials/${detailId}/verdict`, {
        verdict,
        notes: verdictNotes || null,
      });
      message.success("Verdict saved");
      fetchTrials(true);
    } catch (e: any) {
      message.error(`Failed to save verdict: ${e?.message || e}`);
    } finally {
      setSavingVerdict(false);
    }
  };

  const columns: ColumnsType<TrialRow> = [
    {
      title: "Page",
      key: "url",
      width: "26%",
      render: (_: unknown, t: TrialRow) => (
        <div>
          <a href={t.url} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
            {pathOf(t.url)}
          </a>
          <div style={{ fontSize: 11, color: "#888" }}>
            {t.vertical || "—"} · {t.template_type || "—"}
          </div>
        </div>
      ),
    },
    {
      title: "Listings (det / llm / matched)",
      key: "counts",
      width: "13%",
      render: (_: unknown, t: TrialRow) =>
        t.status === "complete" ? (
          <span style={{ fontFamily: "monospace", fontSize: 12 }}>
            {t.det_listing_count} / {t.llm_listing_count} / {t.matched_count}
          </span>
        ) : (
          "—"
        ),
    },
    {
      title: "Listing F1",
      key: "listing_f1",
      width: "8%",
      render: (_: unknown, t: TrialRow) => pct(t.metrics?.listing_f1),
      sorter: (a: TrialRow, b: TrialRow) =>
        (a.metrics?.listing_f1 ?? -1) - (b.metrics?.listing_f1 ?? -1),
    },
    {
      title: "Brand F1",
      key: "brand_f1",
      width: "8%",
      render: (_: unknown, t: TrialRow) => pct(t.metrics?.brand_f1),
      sorter: (a: TrialRow, b: TrialRow) =>
        (a.metrics?.brand_f1 ?? -1) - (b.metrics?.brand_f1 ?? -1),
    },
    {
      title: "Score",
      dataIndex: "score",
      key: "score",
      width: "8%",
      render: (score: number | null) =>
        score == null ? "—" : <Tag color={scoreColor(score)}>{score.toFixed(3)}</Tag>,
      sorter: (a: TrialRow, b: TrialRow) => (a.score ?? -1) - (b.score ?? -1),
    },
    {
      title: "LLM extract",
      dataIndex: "llm_extract_created_at",
      key: "llm_age",
      width: "11%",
      render: (v: string | null) => (
        <span style={{ fontSize: 11, color: "#888" }}>{v ? v.slice(0, 10) : "—"}</span>
      ),
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      width: "9%",
      render: (status: string, t: TrialRow) => {
        const colors: Record<string, string> = {
          pending: "blue",
          complete: "green",
          failed: "red",
        };
        const tag = <Tag color={colors[status] || "default"}>{status}</Tag>;
        return status === "failed" && t.error ? (
          <span title={t.error}>{tag}</span>
        ) : (
          tag
        );
      },
    },
    {
      title: "Verdict",
      dataIndex: "verdict",
      key: "verdict",
      width: "10%",
      render: (v: string | null) =>
        v ? <Tag color={VERDICT_META[v]?.color}>{VERDICT_META[v]?.label || v}</Tag> : "—",
    },
    {
      title: "",
      key: "actions",
      width: "7%",
      render: (_: unknown, t: TrialRow) =>
        t.status === "complete" ? (
          <Button size="small" onClick={() => openDetail(t.id)}>
            Review
          </Button>
        ) : t.status === "failed" ? (
          <Button size="small" danger onClick={() => Modal.error({ title: "Trial error", content: t.error })}>
            Error
          </Button>
        ) : (
          <Spin size="small" />
        ),
    },
  ];

  const summary = data?.summary;
  const comparison = detail?.comparison || {};
  const pairs: any[] = comparison.pairs || [];
  const pageFields = comparison.page_fields || {};
  const reconciled = comparison.reconciled || {};

  return (
    <div style={{ padding: "60px 24px 24px", maxWidth: 1400, margin: "0 auto" }}>
      <div style={{ marginBottom: 24, display: "flex", alignItems: "center", gap: 16 }}>
        <Link href="/sem">
          <Button icon={<ArrowLeftOutlined />}>Back to Catalogue</Button>
        </Link>
        <h1 style={{ margin: 0 }}>SEM Engine Trials</h1>
        <Tag color="purple">deterministic vs LLM</Tag>
        <Button icon={<ReloadOutlined />} onClick={() => fetchTrials()} loading={loading}>
          Refresh
        </Button>
      </div>

      <Alert
        style={{ marginBottom: 16 }}
        type="info"
        showIcon
        message="How to read these results"
        description="Each trial runs the deterministic categoriser on a page and diffs it against the page's latest LLM extract. The LLM extract may be from OLDER HTML, so some diffs are page drift rather than engine error — and the LLM itself can be wrong. A low score means 'different', not 'deterministic wrong'; the verdict buttons record which engine was actually right."
      />

      <Card style={{ marginBottom: 16 }} title="Run trials">
        <Space direction="vertical" style={{ width: "100%" }} size="middle">
          <Space wrap>
            <Text type="secondary">Sample size per vertical:</Text>
            <InputNumber
              min={1}
              max={20}
              value={perVertical}
              onChange={(v) => setPerVertical(v || 3)}
            />
            <Button
              type="primary"
              icon={<ExperimentOutlined />}
              onClick={runSample}
              loading={running}
            >
              Run varied sample
            </Button>
            <Checkbox checked={forceLive} onChange={(e) => setForceLive(e.target.checked)}>
              Fetch live HTML (skip S3 archive — uses ScrapingBee credits)
            </Checkbox>
          </Space>
          <Space.Compact style={{ width: "100%" }}>
            <Input.TextArea
              rows={2}
              placeholder="Or paste specific URLs (whitespace/newline separated) — must already exist in the inventory with an LLM extract"
              value={pastedUrls}
              onChange={(e) => setPastedUrls(e.target.value)}
            />
            <Button onClick={runUrls} loading={running} style={{ height: "auto" }}>
              Run URLs
            </Button>
          </Space.Compact>
        </Space>
      </Card>

      {summary && summary.total > 0 && (
        <Card style={{ marginBottom: 16 }}>
          <Space size="large" wrap>
            <Statistic title="Trials" value={summary.total} />
            <Statistic
              title="Complete"
              value={summary.status_counts?.complete || 0}
              suffix={
                summary.status_counts?.pending
                  ? ` (${summary.status_counts.pending} pending)`
                  : undefined
              }
            />
            <Statistic title="Failed" value={summary.status_counts?.failed || 0} />
            <Statistic
              title="Avg agreement score"
              value={summary.avg_score != null ? summary.avg_score.toFixed(3) : "—"}
            />
            <Statistic title="Reviewed" value={summary.reviewed} />
            <Statistic
              title="Deterministic OK rate (reviewed)"
              value={summary.det_ok_rate != null ? pct(summary.det_ok_rate) : "—"}
            />
          </Space>
          {summary.reviewed > 0 && (
            <div style={{ marginTop: 12 }}>
              {Object.entries(summary.verdict_counts || {}).map(([k, v]) => (
                <Tag key={k} color={VERDICT_META[k]?.color}>
                  {VERDICT_META[k]?.label || k}: {v}
                </Tag>
              ))}
            </div>
          )}
        </Card>
      )}

      <Card>
        <Space style={{ marginBottom: 16 }} wrap>
          <Select
            style={{ width: 200 }}
            placeholder="All verticals"
            allowClear
            value={verticalFilter}
            onChange={(v) => {
              setVerticalFilter(v);
              setPage(1);
            }}
            options={(data?.verticals || []).map((v) => ({ label: v, value: v }))}
          />
          <Select
            style={{ width: 150 }}
            placeholder="All statuses"
            allowClear
            value={statusFilter}
            onChange={(v) => {
              setStatusFilter(v);
              setPage(1);
            }}
            options={[
              { label: "Pending", value: "pending" },
              { label: "Complete", value: "complete" },
              { label: "Failed", value: "failed" },
            ]}
          />
          <Select
            style={{ width: 190 }}
            placeholder="All verdicts"
            allowClear
            value={verdictFilter}
            onChange={(v) => {
              setVerdictFilter(v);
              setPage(1);
            }}
            options={Object.entries(VERDICT_META).map(([value, m]) => ({
              label: m.label,
              value,
            }))}
          />
        </Space>
        <Table
          dataSource={data?.items || []}
          columns={columns}
          rowKey={(r: TrialRow) => r.id}
          loading={loading && !data}
          pagination={{
            current: page,
            pageSize,
            total: data?.total || 0,
            showSizeChanger: true,
            pageSizeOptions: [25, 50, 100],
            onChange: (p, ps) => {
              setPage(p);
              setPageSize(ps);
            },
          }}
          size="small"
        />
      </Card>

      <Modal
        title={detail ? `Trial #${detail.id} — ${pathOf(detail.url)}` : "Trial detail"}
        open={detailId != null}
        onCancel={() => setDetailId(null)}
        footer={null}
        width={1200}
      >
        {detailLoading && (
          <div style={{ textAlign: "center", padding: 40 }}>
            <Spin size="large" />
          </div>
        )}
        {detail && !detailLoading && (
          <div>
            <Space style={{ marginBottom: 12 }} wrap>
              <a href={detail.url} target="_blank" rel="noreferrer">
                {detail.url}
              </a>
              <Tag color={scoreColor(detail.score)}>score {detail.score?.toFixed(3) ?? "—"}</Tag>
              <Tag>listing F1 {pct(detail.metrics?.listing_f1)}</Tag>
              <Tag>brand F1 {pct(detail.metrics?.brand_f1)}</Tag>
              <Tag>product F1 {pct(detail.metrics?.product_f1)}</Tag>
              <Tag>position {pct(detail.metrics?.position_agreement)}</Tag>
              <Tag>affiliate {pct(detail.metrics?.affiliate_agreement)}</Tag>
              <Tag>promo {pct(detail.metrics?.promotion_agreement)}</Tag>
            </Space>
            {detail.llm_extract_created_at && (
              <div style={{ marginBottom: 12 }}>
                <Text type="secondary" style={{ fontSize: 12 }}>
                  Compared against LLM extract #{detail.llm_extract_id} from{" "}
                  {detail.llm_extract_created_at} — diffs may be page drift if the page changed
                  since.
                </Text>
              </div>
            )}

            <Card size="small" title="Page-level fields" style={{ marginBottom: 12 }}>
              <Table
                size="small"
                pagination={false}
                rowKey={(r: any) => r.field}
                dataSource={Object.entries(pageFields).map(([field, v]: [string, any]) => ({
                  field,
                  ...v,
                }))}
                columns={[
                  { title: "Field", dataIndex: "field", width: "20%" },
                  {
                    title: "Deterministic",
                    dataIndex: "det",
                    width: "35%",
                    render: (v: any) => <code style={{ fontSize: 12 }}>{String(v ?? "—")}</code>,
                  },
                  {
                    title: "LLM",
                    dataIndex: "llm",
                    width: "35%",
                    render: (v: any) => <code style={{ fontSize: 12 }}>{String(v ?? "—")}</code>,
                  },
                  {
                    title: "",
                    dataIndex: "match",
                    width: "10%",
                    render: (m: boolean) => matchTag(m),
                  },
                ]}
              />
            </Card>

            <Card
              size="small"
              title={`Matched listings (${pairs.length})`}
              style={{ marginBottom: 12 }}
            >
              <Table
                size="small"
                pagination={false}
                rowKey={(_: any, i?: number) => String(i)}
                dataSource={pairs}
                scroll={{ x: true }}
                columns={[
                  {
                    title: "Matched by",
                    dataIndex: "matched_by",
                    width: 90,
                    render: (v: string) => <Tag>{v}</Tag>,
                  },
                  {
                    title: "Det (pos · brand · product)",
                    key: "det",
                    render: (_: any, p: any) => (
                      <div style={{ fontSize: 12 }}>
                        <Tag>{p.det?.position || p.det?.location}</Tag>
                        <strong>{p.det?.brand_name}</strong>
                        <div style={{ color: "#888" }}>{p.det?.product_name}</div>
                      </div>
                    ),
                  },
                  {
                    title: "LLM (pos · brand · product)",
                    key: "llm",
                    render: (_: any, p: any) => (
                      <div style={{ fontSize: 12 }}>
                        <Tag>{p.llm?.position || p.llm?.location}</Tag>
                        <strong>{p.llm?.brand_name}</strong>
                        <div style={{ color: "#888" }}>{p.llm?.product_name}</div>
                      </div>
                    ),
                  },
                  {
                    title: "Brand",
                    key: "brand_match",
                    width: 70,
                    render: (_: any, p: any) => matchTag(p.fields?.brand_match),
                  },
                  {
                    title: "Product",
                    key: "product_match",
                    width: 70,
                    render: (_: any, p: any) => matchTag(p.fields?.product_match),
                  },
                  {
                    title: "Position",
                    key: "position_match",
                    width: 70,
                    render: (_: any, p: any) => matchTag(p.fields?.position_match),
                  },
                  {
                    title: "Affiliate",
                    key: "affiliate_match",
                    width: 70,
                    render: (_: any, p: any) => matchTag(p.fields?.affiliate_match),
                  },
                  {
                    title: "Promo",
                    key: "promotion_match",
                    width: 70,
                    render: (_: any, p: any) => matchTag(p.fields?.promotion_match),
                  },
                ]}
              />
            </Card>

            <div style={{ display: "flex", gap: 12, marginBottom: 12 }}>
              <Card
                size="small"
                title={`Deterministic only (${(comparison.det_only || []).length})`}
                style={{ flex: 1 }}
              >
                {(comparison.det_only || []).length === 0 ? (
                  <Text type="secondary">None</Text>
                ) : (
                  (comparison.det_only || []).map((li: any, i: number) => (
                    <div key={i} style={{ fontSize: 12, marginBottom: 4 }}>
                      <Tag>{li.position || li.location}</Tag>
                      <strong>{li.brand_name || li.product_name || "(unnamed)"}</strong>{" "}
                      <Text type="secondary">{li.card_type}</Text>
                    </div>
                  ))
                )}
              </Card>
              <Card
                size="small"
                title={`LLM only (${(comparison.llm_only || []).length})`}
                style={{ flex: 1 }}
              >
                {(comparison.llm_only || []).length === 0 ? (
                  <Text type="secondary">None</Text>
                ) : (
                  (comparison.llm_only || []).map((li: any, i: number) => (
                    <div key={i} style={{ fontSize: 12, marginBottom: 4 }}>
                      <Tag>{li.position || li.location}</Tag>
                      <strong>{li.brand_name || li.product_name || "(unnamed)"}</strong>
                    </div>
                  ))
                )}
              </Card>
            </div>

            {reconciled.brands && (
              <Card size="small" title="Reconciled brand_list diff" style={{ marginBottom: 12 }}>
                <Space direction="vertical" size={4} style={{ width: "100%" }}>
                  <div>
                    <Text type="secondary">
                      Common: {(reconciled.brands.common || []).length} · Brand F1:{" "}
                      {pct(reconciled.brands.f1)}
                    </Text>
                  </div>
                  {(reconciled.brands.det_only || []).length > 0 && (
                    <div>
                      <Text type="secondary">Det only: </Text>
                      {(reconciled.brands.det_only || []).map((b: string) => (
                        <Tag key={b} color="blue">
                          {b}
                        </Tag>
                      ))}
                    </div>
                  )}
                  {(reconciled.brands.llm_only || []).length > 0 && (
                    <div>
                      <Text type="secondary">LLM only: </Text>
                      {(reconciled.brands.llm_only || []).map((b: string) => (
                        <Tag key={b} color="orange">
                          {b}
                        </Tag>
                      ))}
                    </div>
                  )}
                </Space>
              </Card>
            )}

            <Card size="small" title="Your verdict">
              <Space direction="vertical" style={{ width: "100%" }}>
                <Radio.Group
                  value={verdict}
                  onChange={(e) => setVerdict(e.target.value)}
                  optionType="button"
                  buttonStyle="solid"
                  options={Object.entries(VERDICT_META).map(([value, m]) => ({
                    label: m.label,
                    value,
                  }))}
                />
                <Input.TextArea
                  rows={2}
                  placeholder="Notes (what differed, which side was right, page drift?)"
                  value={verdictNotes}
                  onChange={(e) => setVerdictNotes(e.target.value)}
                />
                <Space>
                  <Button type="primary" onClick={saveVerdict} loading={savingVerdict}>
                    Save verdict
                  </Button>
                  {detail.verdict_by && (
                    <Text type="secondary" style={{ fontSize: 12 }}>
                      Last verdict by {detail.verdict_by}
                    </Text>
                  )}
                </Space>
              </Space>
            </Card>
          </div>
        )}
      </Modal>
    </div>
  );
}
