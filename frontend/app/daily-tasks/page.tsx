"use client";

import React, { useEffect, useState } from "react";
import axios from "axios";
import { Alert, Badge, Button, Card, Col, DatePicker, Descriptions, Input, message, Modal, Popconfirm, Row, Space, Statistic, Table, Tag, Typography } from "antd";
import { ReloadOutlined } from "@ant-design/icons";
import Link from "next/link";
import dayjs, { Dayjs } from "dayjs";
import { getApiBase } from "@/src/lib/api";

const { Title, Text } = Typography;
const LABEL_COL_WIDTH = 360; // keep all stats tables aligned

interface TaskRun {
  id: number;
  task_name: string;
  started_at: string | null;
  completed_at: string | null;
  status: string;
  stats: any;
}

interface BigQueryDataset {
  property: string;
  dataset: string;
  table: string;
  domain: string;
}

interface BigQueryStatusResponse {
  datasets: BigQueryDataset[];
  last_partition_dates: {
    property: string;
    last_partition_date: string | null;
    date_column?: string;
  }[];
  error: string | null;
  query_project_id?: string;
  sessions_source?: string;
  service_account_email?: string | null;
  session_coverage?: {
    matched_in_bq: number;
    not_in_bq_na: number;
    total_airtable_latest: number;
  };
}

interface UrlNotInBqRow {
  page_id: string;
  url: string;
  page_status: string | null;
  first_seen: string | null;
  last_seen: string | null;
  status_code: number;
}

interface UrlsNotInBqResponse {
  total: number;
  urls: UrlNotInBqRow[];
}

interface DailyMetricsResponse {
  date: string;
  task_runs: TaskRun[];
  inventory: {
    new_pages: number;
    new_pages_normal?: number;
    new_pages_cms_variant?: number;
    cms_variant_records?: number;
    crawler_updated: number;
    crawler_updated_normal?: number;
    crawler_updated_cms_variant?: number;
    crawler_updated_direct_add?: number;
    crawler_updated_direct_add_urls?: string[];
    catalogued_today: number;
    catalogued_from_airtable?: number;
    catalogued_from_crawler?: number;
    catalogued_from_direct_add?: number;
    catalogued_from_direct_add_urls?: string[];
    catalogued_from_backlog?: number;
    status_breakdown: { "200": number; "3xx": number; "404": number };
    airtable_has_null_sessions: number;
    zero_brands_count?: number;
  };
  sessions_sync_status: { enabled_recently: boolean; last_run_at: string | null };
  content_catalogue?: {
    marked_for_refresh?: number;
    catalogued_refresh?: number;
    catalogued_new?: number;
    total_urls?: number;
    completed_via_batch?: number;
    skipped?: boolean;
    skip_reason?: string | null;
  };
}

interface ZeroBrandsUrl {
  page_id: string;
  url: string;
  first_seen: string | null;
  last_seen: string | null;
  primary_category: string | null;
  vertical: string | null;
  page_status: string | null;
  status_code: number;
}

interface ZeroBrandsResponse {
  total: number;
  urls: ZeroBrandsUrl[];
}

interface DailyTasksKillSwitchState {
  stop_requested: boolean;
  updated_at: string | null;
  note: string | null;
}

export default function DailyTasksDashboard() {
  const [selectedDate, setSelectedDate] = useState<Dayjs>(dayjs());
  const [loading, setLoading] = useState(false);
  const [data, setData] = useState<DailyMetricsResponse | null>(null);
  const [statsModal, setStatsModal] = useState<{ open: boolean; taskName: string; stats: any }>({
    open: false,
    taskName: "",
    stats: null,
  });
  const [zeroBrandsModal, setZeroBrandsModal] = useState<{ open: boolean; loading: boolean; data: ZeroBrandsResponse | null; statusFilter: number | null }>({
    open: false,
    loading: false,
    data: null,
    statusFilter: null,
  });
  const [bigqueryStatus, setBigqueryStatus] = useState<BigQueryStatusResponse | null>(null);
  const [bigqueryLoading, setBigqueryLoading] = useState(false);
  const [naBqModal, setNaBqModal] = useState<{ open: boolean; loading: boolean; data: UrlsNotInBqResponse | null }>({
    open: false,
    loading: false,
    data: null,
  });
  const [killSwitch, setKillSwitch] = useState<DailyTasksKillSwitchState | null>(null);
  const [killSwitchError, setKillSwitchError] = useState<string | null>(null);
  const [killSwitchLoading, setKillSwitchLoading] = useState(false);
  const [killActionNote, setKillActionNote] = useState("");
  const [killRequestModal, setKillRequestModal] = useState(false);
  const [urlListModal, setUrlListModal] = useState<{ open: boolean; title: string; urls: string[] }>({
    open: false,
    title: "",
    urls: [],
  });

  const fetchMetrics = async (d: Dayjs) => {
    setLoading(true);
    try {
      const res = await axios.get<DailyMetricsResponse>(`${getApiBase()}/metrics/daily`, {
        params: { d: d.format("YYYY-MM-DD") },
      });
      setData(res.data);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchMetrics(selectedDate);
  }, [selectedDate]);

  const fetchBigqueryStatus = async () => {
    setBigqueryLoading(true);
    try {
      const res = await axios.get<BigQueryStatusResponse>(`${getApiBase()}/metrics/bigquery-status`);
      setBigqueryStatus(res.data);
    } catch (err) {
      setBigqueryStatus({
        datasets: [],
        last_partition_dates: [],
        error: "Failed to fetch",
        session_coverage: { matched_in_bq: 0, not_in_bq_na: 0, total_airtable_latest: 0 },
      });
    } finally {
      setBigqueryLoading(false);
    }
  };

  useEffect(() => {
    fetchBigqueryStatus();
  }, []);

  const fetchKillSwitch = async () => {
    setKillSwitchLoading(true);
    setKillSwitchError(null);
    try {
      const res = await axios.get<DailyTasksKillSwitchState>(`${getApiBase()}/metrics/daily-tasks-control`);
      setKillSwitch(res.data);
    } catch (e) {
      console.error(e);
      setKillSwitch(null);
      const ax = e as { response?: { data?: { detail?: unknown } }; message?: string };
      const d = ax.response?.data?.detail;
      const detail =
        typeof d === "string" ? d : Array.isArray(d) ? d.map((x) => (x as { msg?: string })?.msg ?? "").join(" ") : ax.message;
      const msg = detail || "Could not load kill switch. Check that NEXT_PUBLIC_API_URL points at the app API (e.g. .../sem-api) and the daily_tasks_control table exists.";
      setKillSwitchError(msg);
      message.error("Kill switch status failed to load. Buttons below still work if the write API is up.");
    } finally {
      setKillSwitchLoading(false);
    }
  };

  useEffect(() => {
    fetchKillSwitch();
  }, []);

  const postRequestStop = async (note: string | null) => {
    setKillSwitchLoading(true);
    try {
      await axios.post(`${getApiBase()}/metrics/daily-tasks-control/request-stop`, { note: note || null });
      message.success(
        "Stop requested. The job will abort on the next DB commit, or within ~5 minutes during long work."
      );
      setKillRequestModal(false);
      setKillActionNote("");
      await fetchKillSwitch();
    } catch (e: any) {
      message.error(e?.response?.data?.detail || "Failed to request stop");
    } finally {
      setKillSwitchLoading(false);
    }
  };

  const postClearStop = async () => {
    setKillSwitchLoading(true);
    try {
      await axios.post(`${getApiBase()}/metrics/daily-tasks-control/clear`, {});
      message.success("Stop flag cleared.");
      await fetchKillSwitch();
    } catch (e: any) {
      message.error(e?.response?.data?.detail || "Failed to clear");
    } finally {
      setKillSwitchLoading(false);
    }
  };

  const parseStats = (stats: any): any => {
    if (!stats) return null;

    // If stats is a JSON string, try to parse it first
    if (typeof stats === "string") {
      const trimmed = stats.trim();
      if ((trimmed.startsWith("{") && trimmed.endsWith("}")) || (trimmed.startsWith("[") && trimmed.endsWith("]"))) {
        try {
          return JSON.parse(trimmed);
        } catch {
          return null;
        }
      }
      return null;
    }

    return stats;
  };

  const formatTaskName = (name: string) => name.replace(/_/g, " ").replace(/\b\w/g, (l) => l.toUpperCase());

  const fetchUrlsNotInBq = async () => {
    setNaBqModal({ open: true, loading: true, data: null });
    try {
      const res = await axios.get<UrlsNotInBqResponse>(`${getApiBase()}/metrics/urls-not-in-bq`);
      setNaBqModal({ open: true, loading: false, data: res.data });
    } catch (e) {
      console.error("Failed to fetch URLs not in BQ:", e);
      setNaBqModal({ open: true, loading: false, data: { total: 0, urls: [] } });
    }
  };

  const openUrlListModal = (title: string, urls: string[] | undefined) => {
    if (!urls || urls.length === 0) return;
    setUrlListModal({ open: true, title, urls });
  };

  const renderClickableUrlCount = (label: string, count: number | undefined, urls: string[] | undefined) => {
    const displayCount = urls && urls.length > 0 ? urls.length : (count ?? 0);
    if (displayCount <= 0) return null;
    const hasUrls = Boolean(urls && urls.length > 0);
    return (
      <div
        style={{ cursor: hasUrls ? "pointer" : "default", textDecoration: hasUrls ? "underline" : "none" }}
        onClick={() => openUrlListModal(label, urls)}
      >
        {label}: {displayCount}
      </div>
    );
  };

  const fetchZeroBrandsUrls = async (statusCode: number | null = null) => {
    setZeroBrandsModal({ ...zeroBrandsModal, loading: true, statusFilter: statusCode });
    try {
      const params: any = {};
      if (statusCode !== null) {
        params.status_code = statusCode;
      }
      const res = await axios.get<ZeroBrandsResponse>(`${getApiBase()}/metrics/zero-brands-urls`, { params });
      setZeroBrandsModal({ open: true, loading: false, data: res.data, statusFilter: statusCode });
    } catch (error) {
      console.error("Failed to fetch zero brands URLs:", error);
      setZeroBrandsModal({ ...zeroBrandsModal, loading: false });
    }
  };

  const renderStatsModalContent = () => {
    const stats = parseStats(statsModal.stats);
    if (!stats) return <Text type="secondary">No stats available</Text>;

    const formatLabel = (str: string) => str.replace(/_/g, " ").replace(/\b\w/g, (l) => l.toUpperCase());
    const prettifyLabel = (key: string): string => {
      // Custom label overrides — keep wording plain and consistent
      if (key === "unique_urls") return "Unique Urls (BQ)";
      if (key === "database_urls") return "Database Urls (airtable linked)";
      if (key === "new_urls_normal") return "New URLs (standard)";
      if (key === "new_urls_cms_variant") return "New URLs (CMS variant ?check=b)";
      if (key === "cms_variant_records") return "CMS Variant Records";
      if (key === "from_airtable") return "Marked for Catalogue (from Airtable)";
      if (key === "from_crawler") return "Marked for Catalogue (from Crawler)";
      if (key === "from_backlog") return "Marked for Catalogue (from Backlog)";
      if (key === "from_direct_add") return "Catalogued (Direct Add Recatalogue)";
      if (key === "from_direct_add_urls") return "Direct Add URLs Catalogued";
      // Pillar / subsection titles
      if (key === "sem" || key === "sem_recatalogue") return "1. SEM";
      if (key === "content" || key === "content_recatalogue") return "2. Content";
      if (key === "preflight") return "Preflight (connectors)";
      if (key === "airtable_sem") return "Airtable (SEM)";
      if (key === "airtable_content") return "Airtable (Content / SEO)";
      if (key === "updated_urls_check") return "Updated URLs (Crawler + Partner Hubs)";
      if (key === "google_ads_traffic" || key === "google_ads_sync") return "Google Ads traffic sync";
      if (key === "ads_inventory_sync" || key === "ads_missing_to_sem") {
        return "Google Ads → SEM inventory (missing LPs)";
      }
      if (key === "cataloguer") return "SEM cataloguer";
      if (key === "content_catalogue" || key === "catalogue") return "Content catalogue";
      if (key === "brand_refresh") return "Brand refresh";
      if (key === "sessions_sync") return "SEM sessions (BQ)";
      if (key === "content_sessions_sync") return "Content sessions (BQ)";
      if (key === "shared") return "Shared / other";
      // A3 SEM — source volumes
      if (key === "crawler_pages_checked") return "Crawler API — page rows returned";
      if (key === "partner_hub_pages_checked") return "Partner Hubs — page rows returned";
      if (key === "partner_hubs_skipped" || key === "partner_hub_skipped") return "Partner Hubs skipped";
      if (key === "partner_hubs_skip_reason" || key === "partner_hub_skip_reason") return "Partner Hubs skip reason";
      if (key === "updated_unique_total") return "Unique updated URLs (both APIs combined)";
      if (key === "updated_from_crawler") return "Unique updated — Crawler API";
      if (key === "updated_from_partner_hub") return "Unique updated — Partner Hubs";
      if (key === "updated_seen_in_both_apis") return "Unique updated — seen in BOTH APIs";
      if (key === "updated_crawler_only") return "Unique updated — Crawler only";
      if (key === "updated_partner_hub_only") return "Unique updated — Partner Hubs only";
      if (key === "updated_and_in_sem" || key === "found_in_db") return "Updated & found in SEM";
      if (key === "updated_and_in_sem_standard" || key === "found_in_db_normal") {
        return "Updated & in SEM — standard URLs";
      }
      if (key === "updated_and_in_sem_cms_variant" || key === "found_in_db_cms_variant") {
        return "Updated & in SEM — CMS variants (?check=b)";
      }
      if (key === "marked_for_recatalogue") return "Marked for recatalogue";
      if (key === "marked_standard" || key === "marked_normal") {
        return "Marked — standard URLs";
      }
      if (key === "marked_cms_variant") return "Marked — CMS variants (?check=b)";
      if (key === "marked_direct_add") return "Marked — direct-add pages";
      if (key === "marked_direct_add_urls") return "Direct-add URLs marked";
      if (key === "urls_to_recatalogue" || key === "updated_urls" || key === "updated_urls_found_in_db") {
        return "SEM URLs queued for recatalogue";
      }
      if (key === "skipped_catalogued_today" || key === "skipped_recently_catalogued") {
        return "Skipped — already catalogued today";
      }
      if (key === "skipped_already_pending") return "Skipped — already pending";
      if (key === "missing_from_sem" || key === "not_in_sem") {
        return "Missing from SEM (count)";
      }
      if (key === "missing_from_sem_urls" || key === "updated_urls_not_in_db") {
        return "Missing from SEM — all URLs";
      }
      if (key === "missing_from_sem_via_crawler" || key === "not_found_in_db_crawler") {
        return "Missing from SEM — via Crawler";
      }
      if (key === "missing_from_sem_via_partner_hub" || key === "not_found_in_db_partner_hub") {
        return "Missing from SEM — via Partner Hubs";
      }
      if (key === "missing_from_sem_in_content" || key === "not_in_sem_but_in_content") {
        return "Missing from SEM — but in Content DB";
      }
      if (key === "missing_from_sem_in_content_urls" || key === "not_in_sem_but_in_content_urls") {
        return "URLs missing from SEM (in Content DB)";
      }
      if (key === "missing_from_both" || key === "not_in_sem_nor_content") {
        return "Missing from SEM and Content";
      }
      if (key === "missing_from_both_urls" || key === "not_in_sem_nor_content_urls") {
        return "URLs missing from SEM and Content";
      }
      // A3 Content
      if (key === "updated_unique_seen") return "Unique updated URLs seen (from APIs)";
      if (key === "found_in_content") return "Updated & found in Content DB";
      if (key === "found_in_content_urls") return "Updated URLs found in Content DB";
      if (key === "not_in_content") return "Updated but not in Content DB";
      if (key === "marked_urls" || key === "content_marked_urls") return "Content URLs marked for recatalogue";
      if (key === "content_marked_for_recatalogue") return "Marked for recatalogue";
      if (key === "content_skipped_already_pending") return "Skipped — already pending";
      // Ads → SEM
      if (key === "scope") return "Scope";
      if (key === "missing_found") return "Missing Ads LPs found";
      if (key === "missing_urls") return "Missing Ads LP URLs";
      if (key === "marked_for_catalogue") return "Marked for SEM catalogue";
      if (key === "urls_marked_for_catalogue") return "URLs marked for SEM catalogue";
      if (key === "page_ids_sample") return "New page_id sample";
      if (key === "note") return "Note";
      // Preflight
      if (key === "ok") return "Gate passed";
      if (key === "counts") return "Status counts";
      if (key === "blocking") return "Blocking failures";
      if (key === "results") return "All connector checks";
      // Airtable
      if (key === "total_airtable") return "Airtable records fetched";
      if (key === "airtable_records") return "Airtable records fetched";
      if (key === "rows_inserted") return "Rows inserted";
      if (key === "rows_updated") return "Rows updated";
      if (key === "skipped_unchanged") return "Skipped — unchanged";
      if (key === "skipped_no_url") return "Skipped — no URL";
      if (key === "new_urls_list") return "New SEM URLs added";
      if (key === "discovery") return "Sources checked";
      if (key === "crawler" || key === "updates_check") return "Updated URLs Check";
      if (key === "airtable") return "Airtable";
      if (key === "content_airtable") return "Airtable (Content / SEO)";
      return formatLabel(key);
    };

    const formatStatItem = (v: unknown): string => {
      if (v === null || v === undefined) return "";
      if (typeof v === "object") {
        const o = v as Record<string, unknown>;
        if ("customer_id" in o && "error" in o) {
          return `${o.customer_id}: ${o.error}`;
        }
        return JSON.stringify(v, null, 2);
      }
      return String(v);
    };

    const isPlainObject = (v: unknown): v is Record<string, any> =>
      Boolean(v) && typeof v === "object" && !Array.isArray(v);

    const CONTENT_KEYS = new Set([
      "content_marked_for_recatalogue",
      "content_marked_urls",
      "content_skipped_already_pending",
      "marked_urls",
      "found_in_content",
      "found_in_content_urls",
      "not_in_content",
      "updated_unique_seen",
    ]);

    // Legacy noisy keys we no longer show (replaced by clearer SEM/Content split)
    const A3_HIDE_KEYS = new Set([
      "checked",
      "not_found_in_db",
      "not_found_in_db_normal",
      "not_found_in_db_cms_variant",
      "not_found_in_db_crawler",
      "not_found_in_db_partner_hub",
      "updated_urls_found_in_db",
      "from_crawler_only",
      "from_partner_hub_only",
      "from_both_sources",
      "marked_from_crawler_only",
      "marked_from_partner_hub_only",
      "marked_from_both_sources",
      "discovery",
      "version",
    ]);

    const extractA3Parts = (obj: Record<string, any>): { sem?: Record<string, any>; content?: Record<string, any> } => {
      if (isPlainObject(obj.sem) || isPlainObject(obj.content) || isPlainObject(obj.sem_recatalogue)) {
        return {
          sem: (obj.sem || obj.sem_recatalogue) as Record<string, any> | undefined,
          content: (obj.content || obj.content_recatalogue) as Record<string, any> | undefined,
        };
      }
      const looksLikeA3 =
        "checked" in obj ||
        "crawler_pages_checked" in obj ||
        "marked_for_recatalogue" in obj ||
        "content_marked_for_recatalogue" in obj ||
        "updated_urls_not_in_db" in obj;
      if (!looksLikeA3) return {};
      const sem: Record<string, any> = {};
      const content: Record<string, any> = {};
      for (const [k, v] of Object.entries(obj)) {
        if (A3_HIDE_KEYS.has(k) && k !== "marked_for_recatalogue") continue;
        if (CONTENT_KEYS.has(k)) {
          if (k === "content_marked_for_recatalogue") content.marked_for_recatalogue = v;
          else if (k === "content_marked_urls") content.marked_urls = v;
          else if (k === "content_skipped_already_pending") content.skipped_already_pending = v;
          else content[k] = v;
        } else if (!["marked_normal", "marked_cms_variant", "marked_direct_add", "marked_direct_add_urls"].includes(k)) {
          sem[k] = v;
        }
      }
      return { sem, content };
    };

    /** Group orchestrator siblings under SEM vs Content (Airtable, A3, Ads, catalogue). */
    const regroupOrchestratorStats = (raw: Record<string, any>): Record<string, any> => {
      const looksOrchestrator =
        isPlainObject(raw.airtable) ||
        isPlainObject(raw.content_airtable) ||
        isPlainObject(raw.crawler) ||
        isPlainObject(raw.updates_check) ||
        isPlainObject(raw.ads_inventory_sync) ||
        isPlainObject(raw.preflight);
      if (!looksOrchestrator) return raw;
      // Already regrouped into pillars
      if (isPlainObject(raw.sem) && (isPlainObject(raw.sem.airtable_sem) || isPlainObject(raw.sem.updated_urls_check))) {
        return raw;
      }

      const out: Record<string, any> = {};
      if (isPlainObject(raw.preflight)) out.preflight = raw.preflight;

      const a3 = isPlainObject(raw.crawler)
        ? extractA3Parts(raw.crawler)
        : isPlainObject(raw.updates_check)
          ? extractA3Parts(raw.updates_check)
          : {};

      const sem: Record<string, any> = {};
      if (isPlainObject(raw.airtable)) sem.airtable_sem = raw.airtable;
      if (isPlainObject(a3.sem)) sem.updated_urls_check = a3.sem;
      if (isPlainObject(raw.google_ads_sync)) sem.google_ads_traffic = raw.google_ads_sync;
      if (isPlainObject(raw.ads_inventory_sync)) sem.ads_missing_to_sem = raw.ads_inventory_sync;
      if (isPlainObject(raw.sessions_sync)) sem.sessions_sync = raw.sessions_sync;
      if (isPlainObject(raw.cataloguer)) sem.cataloguer = raw.cataloguer;
      if (Object.keys(sem).length) out.sem = sem;

      const content: Record<string, any> = {};
      if (isPlainObject(raw.content_airtable)) content.airtable_content = raw.content_airtable;
      if (isPlainObject(a3.content)) content.updated_urls_check = a3.content;
      if (isPlainObject(raw.content_sessions_sync)) content.content_sessions_sync = raw.content_sessions_sync;
      if (isPlainObject(raw.content_catalogue)) content.content_catalogue = raw.content_catalogue;
      if (isPlainObject(raw.content_catalogue_batch)) {
        content.content_catalogue_batch = raw.content_catalogue_batch;
      }
      if (isPlainObject(raw.brand_refresh)) content.brand_refresh = raw.brand_refresh;
      if (Object.keys(content).length) out.content = content;

      const shared: Record<string, any> = {};
      const consumed = new Set([
        "preflight",
        "airtable",
        "content_airtable",
        "crawler",
        "updates_check",
        "google_ads_sync",
        "ads_inventory_sync",
        "sessions_sync",
        "cataloguer",
        "content_sessions_sync",
        "content_catalogue",
        "content_catalogue_batch",
        "brand_refresh",
        "version",
        "aborted",
        "abort_reason",
        "stopped_by",
      ]);
      for (const [k, v] of Object.entries(raw)) {
        if (consumed.has(k) || !isPlainObject(v)) continue;
        shared[k] = v;
      }
      if (Object.keys(shared).length) out.shared = shared;

      return Object.keys(out).length ? out : raw;
    };

    const renderCheckRow = (v: Record<string, unknown>): React.ReactNode => {
      const status = String(v.status ?? "");
      const color =
        status === "OK" ? "green" : status === "FAIL" ? "red" : status === "WARN" ? "orange" : "default";
      return (
        <div style={{ display: "flex", gap: 8, alignItems: "flex-start", flexWrap: "wrap" }}>
          <Tag color={color} style={{ marginInlineEnd: 0 }}>{status || "?"}</Tag>
          <Text strong style={{ fontSize: 12 }}>{String(v.name ?? "")}</Text>
          {v.phase != null && <Text type="secondary" style={{ fontSize: 11 }}>({String(v.phase)})</Text>}
          {v.ms != null && <Text type="secondary" style={{ fontSize: 11 }}>{String(v.ms)}ms</Text>}
          {v.detail != null && v.detail !== "" && (
            <Text style={{ fontSize: 12, color: "#4b5563", wordBreak: "break-word" }}>
              {String(v.detail)}
            </Text>
          )}
        </div>
      );
    };

    const renderLeafValue = (val: any): React.ReactNode => {
      if (Array.isArray(val)) {
        if (val.length === 0) return <Text type="secondary">None</Text>;
        return (
          <div style={{ maxHeight: "320px", overflow: "auto" }}>
            {val.map((v, i) => {
              const isObj = isPlainObject(v);
              // Preflight check row
              if (isObj && ("status" in v) && ("name" in v)) {
                return (
                  <div
                    key={i}
                    style={{
                      background: "#f3f4f6",
                      borderRadius: 6,
                      padding: "8px 10px",
                      marginBottom: 8,
                    }}
                  >
                    {renderCheckRow(v)}
                  </div>
                );
              }
              // Ads marked URL row
              if (isObj && "url" in v && ("marked_for_catalogue" in v || "page_id" in v)) {
                return (
                  <div
                    key={i}
                    style={{
                      background: "#f3f4f6",
                      borderRadius: 6,
                      padding: "8px 10px",
                      marginBottom: 8,
                      fontSize: 12,
                      wordBreak: "break-all",
                    }}
                  >
                    <div><code style={{ background: "transparent" }}>{String(v.url)}</code></div>
                    <div style={{ marginTop: 4, display: "flex", gap: 8, flexWrap: "wrap" }}>
                      {v.page_id != null && <Tag>{String(v.page_id)}</Tag>}
                      {"marked_for_catalogue" in v && (
                        <Tag color={v.marked_for_catalogue ? "green" : "default"}>
                          {v.marked_for_catalogue ? "Marked for catalogue" : "Not marked"}
                        </Tag>
                      )}
                      {v.total_clicks != null && (
                        <Text type="secondary">clicks: {String(v.total_clicks)}</Text>
                      )}
                    </div>
                  </div>
                );
              }
              return (
                <div
                  key={i}
                  style={{
                    background: "#f3f4f6",
                    borderRadius: 6,
                    padding: "8px 10px",
                    marginBottom: 8,
                    fontSize: 12,
                    color: "#374151",
                    wordBreak: "break-all",
                  }}
                >
                  <code style={{ background: "transparent", whiteSpace: "pre-wrap" }}>
                    {formatStatItem(v)}
                  </code>
                </div>
              );
            })}
          </div>
        );
      }
      if (typeof val === "boolean") {
        return <Tag color={val ? "green" : "default"}>{val ? "Yes" : "No"}</Tag>;
      }
      if (isPlainObject(val)) {
        // Compact status counts (OK/FAIL/WARN/SKIP)
        const keys = Object.keys(val);
        if (keys.every((k) => ["OK", "FAIL", "WARN", "SKIP"].includes(k))) {
          return (
            <Space size={4} wrap>
              {keys.map((k) => (
                <Tag
                  key={k}
                  color={k === "OK" ? "green" : k === "FAIL" ? "red" : k === "WARN" ? "orange" : "default"}
                >
                  {k}: {String(val[k])}
                </Tag>
              ))}
            </Space>
          );
        }
        return <Text code>{JSON.stringify(val, null, 2)}</Text>;
      }
      return <Text>{String(val)}</Text>;
    };

    const renderObjectSection = (obj: Record<string, any>): React.ReactNode => {
      const leafEntries = Object.entries(obj).filter(([k, v]) => {
        if (k === "output_file" || isPlainObject(v) || A3_HIDE_KEYS.has(k)) return false;
        // Skip null Partner Hub skip reason when not skipped
        if (k === "partner_hubs_skip_reason" || k === "partner_hub_skip_reason") {
          if (v == null || v === "") return false;
        }
        return true;
      });
      const nestedOrder = [
        "preflight",
        "sem",
        "content",
        "shared",
        "airtable_sem",
        "updated_urls_check",
        "google_ads_traffic",
        "ads_missing_to_sem",
        "sessions_sync",
        "cataloguer",
        "airtable_content",
        "content_sessions_sync",
        "content_catalogue",
        "content_catalogue_batch",
        "brand_refresh",
      ];
      const nestedEntries = Object.entries(obj)
        .filter(([k, v]) => k !== "output_file" && isPlainObject(v) && !A3_HIDE_KEYS.has(k))
        .sort(([a], [b]) => {
          const ia = nestedOrder.indexOf(a);
          const ib = nestedOrder.indexOf(b);
          return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
        });
      return (
        <Space direction="vertical" size="small" style={{ width: "100%" }}>
          {leafEntries.length > 0 && (
            <Descriptions
              column={1}
              size="small"
              bordered
              labelStyle={{ width: LABEL_COL_WIDTH, minWidth: LABEL_COL_WIDTH, flexBasis: LABEL_COL_WIDTH }}
              contentStyle={{ width: "100%" }}
            >
              {leafEntries.map(([k, v]) => (
                <Descriptions.Item key={k} label={prettifyLabel(k)} span={1}>
                  {renderLeafValue(v)}
                </Descriptions.Item>
              ))}
            </Descriptions>
          )}
          {nestedEntries.map(([k, v]) => (
            <div key={k}>
              <Title level={5} style={{ marginBottom: 8, color: "#0958d9", fontSize: 14 }}>
                {prettifyLabel(k)}
              </Title>
              {renderObjectSection(v as Record<string, any>)}
            </div>
          ))}
        </Space>
      );
    };

    // Check if stats has nested objects (like crawler, airtable, cataloguer)
    const hasNestedObjects = Object.values(stats).some((v) => isPlainObject(v));

    if (hasNestedObjects) {
      const displayStats = regroupOrchestratorStats(stats as Record<string, any>);
      const topOrder = ["preflight", "sem", "content", "shared"];
      const entries = Object.entries(displayStats)
        .filter(([, v]) => isPlainObject(v))
        .sort(([a], [b]) => {
          const ia = topOrder.indexOf(a);
          const ib = topOrder.indexOf(b);
          return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
        });
      return (
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          {entries.map(([key, value]) => (
            <div key={key}>
              <Title level={5} style={{ marginBottom: 12, color: "#1890ff" }}>
                {prettifyLabel(key)}
              </Title>
              {renderObjectSection(value as Record<string, any>)}
            </div>
          ))}
        </Space>
      );
    }

    // Flat structure
    const items = Object.entries(stats)
      .filter(([k]) => k !== "output_file")
      .map(([key, value]) => (
        <Descriptions.Item key={key} label={prettifyLabel(key)} span={1}>
          {renderLeafValue(value)}
        </Descriptions.Item>
      ));

    return (
      <Descriptions
        column={1}
        size="small"
        bordered
        labelStyle={{ width: LABEL_COL_WIDTH, minWidth: LABEL_COL_WIDTH, flexBasis: LABEL_COL_WIDTH }}
        contentStyle={{ width: "100%" }}
      >
        {items}
      </Descriptions>
    );
  };

  // Group task runs by task_name to determine run numbers
  const getTaskRunNumber = (taskName: string, currentRun: TaskRun, allRuns: TaskRun[]): number | null => {
    const sameTaskRuns = allRuns.filter((r) => r.task_name === taskName).sort((a, b) => {
      const timeA = a.started_at ? new Date(a.started_at).getTime() : 0;
      const timeB = b.started_at ? new Date(b.started_at).getTime() : 0;
      return timeA - timeB;
    });
    if (sameTaskRuns.length <= 1) return null; // No run number if only one run
    const index = sameTaskRuns.findIndex((r) => r.id === currentRun.id);
    return index >= 0 ? index + 1 : null;
  };

  const taskColumns = [
    {
      title: "Task",
      dataIndex: "task_name",
      key: "task_name",
      width: 200,
      render: (n: string, record: TaskRun) => {
        const runNumber = getTaskRunNumber(n, record, data?.task_runs || []);
        const displayName = formatTaskName(n);
        return (
          <span style={{ fontWeight: 600 }}>
            {displayName}
            {runNumber !== null && <span style={{ color: "#8c8c8c", fontWeight: 400, marginLeft: 8 }}>(Run {runNumber})</span>}
          </span>
        );
      },
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      render: (s: string) => {
        const color: Record<string, string> = { running: "blue", completed: "green", failed: "red" };
        return <Tag color={color[s] || "default"}>{s?.toUpperCase()}</Tag>;
      },
      width: 120,
    },
    { title: "Started", dataIndex: "started_at", key: "started_at", width: 220, render: (v: string) => (v ? new Date(v).toLocaleString() : "-") },
    { title: "Completed", dataIndex: "completed_at", key: "completed_at", width: 220, render: (v: string) => (v ? new Date(v).toLocaleString() : "-") },
    {
      title: "Stats",
      key: "stats",
      width: 100,
      align: "center",
      render: (_: any, r: TaskRun) => {
        const stats = parseStats(r.stats);
        if (!stats) return <Text type="secondary">-</Text>;
        return (
          <Button
            size="small"
            type="primary"
            ghost
            shape="round"
            onClick={() => setStatsModal({ open: true, taskName: r.task_name, stats: r.stats })}
          >
            View
          </Button>
        );
      },
    },
  ];

  return (
    <div style={{ padding: "40px 24px 24px", maxWidth: 1280, margin: "0 auto" }}>
    <Space direction="vertical" size={24} style={{ width: "100%" }}>
      <Title level={3} style={{ marginBottom: 0 }}>Daily Tasks</Title>
      <Text type="secondary">View orchestration status and inventory by day</Text>

      <Card size="small" styles={{ body: { paddingBottom: 8 } }}>
        <Space>
          <Text strong>Select date</Text>
          <DatePicker value={selectedDate} onChange={(d) => d && setSelectedDate(d)} allowClear={false} />
          {data?.sessions_sync_status?.enabled_recently ? (
            <Badge status="success" text="Sessions Sync: Enabled" />
          ) : (
            <Badge status="default" text="Sessions Sync: Disabled" />
          )}
        </Space>
      </Card>

      <Card
        title="Daily orchestrator kill switch"
        variant="outlined"
        size="small"
        extra={
          <Button size="small" onClick={fetchKillSwitch} loading={killSwitchLoading}>
            Refresh
          </Button>
        }
      >
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          <Text type="secondary" style={{ fontSize: 13 }}>
            For the <Text strong>ECS / cron</Text> <Text code>run_daily_tasks</Text> job: sets{" "}
            <Text code>daily_tasks_control.stop_requested</Text> in the app database. The runner checks this
            before each ORM <Text code>commit</Text>, on a background poll every 5 minutes, and between
            long-running steps (ScrapingBee / LLM / BigQuery / Ads).
          </Text>
          {killSwitchError && (
            <Alert
              type="warning"
              showIcon
              message="Could not read status from API"
              description={killSwitchError}
            />
          )}
          {killSwitchLoading && !killSwitch && !killSwitchError && (
            <Text type="secondary">Loading status…</Text>
          )}
          {killSwitch && (
            <>
              <div>
                <Tag color={killSwitch.stop_requested ? "error" : "default"}>
                  {killSwitch.stop_requested ? "Stop requested" : "No stop requested"}
                </Tag>
                {killSwitch.updated_at && (
                  <Text type="secondary" style={{ marginLeft: 12, fontSize: 12 }}>
                    Updated {new Date(killSwitch.updated_at).toLocaleString()}
                  </Text>
                )}
              </div>
              {killSwitch.note && (
                <Text type="secondary" style={{ fontSize: 12 }}>
                  Note: {killSwitch.note}
                </Text>
              )}
            </>
          )}
          <Space wrap>
            <Button
              danger
              type="primary"
              disabled={Boolean(killSwitch?.stop_requested)}
              loading={killSwitchLoading}
              onClick={() => setKillRequestModal(true)}
            >
              Request stop
            </Button>
            <Popconfirm
              title="Clear the stop flag without waiting for the job? Use this if you changed your mind before the run hits a commit, or to reset the row."
              okText="Clear"
              cancelText="Cancel"
              onConfirm={postClearStop}
            >
              <Button
                disabled={Boolean(killSwitch) && !killSwitch?.stop_requested}
                loading={killSwitchLoading}
              >
                Clear stop flag
              </Button>
            </Popconfirm>
          </Space>
        </Space>
        <Modal
          title="Request stop"
          open={killRequestModal}
          okText="Request stop"
          okButtonProps={{ danger: true }}
          onCancel={() => setKillRequestModal(false)}
          onOk={() => postRequestStop(killActionNote.trim() || null)}
        >
          <p style={{ marginBottom: 8 }}>
            This updates the MySQL control row. The job aborts on the next DB <code>commit</code>, or within
            about 5 minutes during long work that is not committing.
          </p>
          <Text type="secondary" style={{ display: "block", marginBottom: 6 }}>
            Optional note (stored on the control row)
          </Text>
          <Input.TextArea
            rows={2}
            value={killActionNote}
            onChange={(e) => setKillActionNote(e.target.value)}
            placeholder="e.g. Stopping for deploy"
            maxLength={2000}
            showCount
          />
        </Modal>
      </Card>

      <Card loading={loading} title={`Task Runs — ${selectedDate.format("YYYY-MM-DD")}`} variant="outlined" size="small" className="elevate">
        <Table
          rowKey={(r) => r.id}
          columns={taskColumns as any}
          dataSource={(data?.task_runs || []).filter((t) => t.task_name !== "llm_cataloguing")}
          pagination={false}
          size="small"
          bordered
          sticky
          scroll={{ x: 1100 }}
        />
      </Card>

      <Card loading={loading} title="Inventory" variant="outlined">
        <Row gutter={[16, 16]}>
          <Col xs={12} sm={8} md={6} lg={4}>
            <Statistic 
              title="New Pages (from Airtable)" 
              value={data?.inventory.new_pages || 0}
              suffix={
                (data?.inventory.new_pages_normal !== undefined || data?.inventory.new_pages_cms_variant !== undefined) ? (
                  <div style={{ fontSize: 12, color: "#8c8c8c", marginTop: 4 }}>
                    {data?.inventory.new_pages_normal !== undefined && (
                      <div>Normal: {data.inventory.new_pages_normal}</div>
                    )}
                    {data?.inventory.new_pages_cms_variant !== undefined && (
                      <div>CMS Variant: {data.inventory.new_pages_cms_variant}</div>
                    )}
                  </div>
                ) : null
              }
            />
          </Col>
          <Col xs={12} sm={8} md={6} lg={5}>
            <Statistic 
              title="Updated Pages (Crawler + Partner Hubs)" 
              value={data?.inventory.crawler_updated || 0}
              suffix={
                (data?.inventory.crawler_updated_normal !== undefined
                  || data?.inventory.crawler_updated_cms_variant !== undefined
                  || (data?.inventory.crawler_updated_direct_add ?? 0) > 0) ? (
                  <div style={{ fontSize: 12, color: "#8c8c8c", marginTop: 4 }}>
                    {data?.inventory.crawler_updated_normal !== undefined && (
                      <div>Normal: {data.inventory.crawler_updated_normal}</div>
                    )}
                    {data?.inventory.crawler_updated_cms_variant !== undefined && (
                      <div>CMS Variant: {data.inventory.crawler_updated_cms_variant}</div>
                    )}
                    {renderClickableUrlCount(
                      "Direct add marked",
                      data?.inventory.crawler_updated_direct_add,
                      data?.inventory.crawler_updated_direct_add_urls,
                    )}
                  </div>
                ) : (
                  renderClickableUrlCount(
                    "Direct add marked",
                    data?.inventory.crawler_updated_direct_add,
                    data?.inventory.crawler_updated_direct_add_urls,
                  )
                )
              }
            />
          </Col>
          {data?.inventory.cms_variant_records !== undefined && data.inventory.cms_variant_records > 0 && (
            <Col xs={12} sm={8} md={6} lg={4}>
              <Statistic 
                title="CMS Variant Records" 
                value={data.inventory.cms_variant_records}
                valueStyle={{ color: "#1890ff" }}
              />
            </Col>
          )}
          <Col xs={12} sm={8} md={6} lg={4}>
            <Statistic 
              title="Catalogued Today" 
              value={data?.inventory.catalogued_today || 0}
              suffix={
                (data?.inventory.catalogued_from_airtable !== undefined
                  || data?.inventory.catalogued_from_crawler !== undefined
                  || data?.inventory.catalogued_from_backlog !== undefined
                  || (data?.inventory.catalogued_from_direct_add ?? 0) > 0) ? (
                  <div style={{ fontSize: 12, color: "#8c8c8c", marginTop: 4 }}>
                    {data?.inventory.catalogued_from_airtable !== undefined && data.inventory.catalogued_from_airtable > 0 && (
                      <div>From Airtable: {data.inventory.catalogued_from_airtable}</div>
                    )}
                    {data?.inventory.catalogued_from_crawler !== undefined && data.inventory.catalogued_from_crawler > 0 && (
                      <div>From Crawler: {data.inventory.catalogued_from_crawler}</div>
                    )}
                    {data?.inventory.catalogued_from_backlog !== undefined && data.inventory.catalogued_from_backlog > 0 && (
                      <div>From Backlog: {data.inventory.catalogued_from_backlog}</div>
                    )}
                    {renderClickableUrlCount(
                      "Direct add recatalogued",
                      data?.inventory.catalogued_from_direct_add,
                      data?.inventory.catalogued_from_direct_add_urls,
                    )}
                  </div>
                ) : (
                  renderClickableUrlCount(
                    "Direct add recatalogued",
                    data?.inventory.catalogued_from_direct_add,
                    data?.inventory.catalogued_from_direct_add_urls,
                  )
                )
              }
            />
          </Col>
          <Col xs={12} sm={8} md={6} lg={4}><Statistic title="Status 200" value={data?.inventory.status_breakdown["200"] || 0} /></Col>
          <Col xs={12} sm={8} md={6} lg={4}><Statistic title="Status 3xx" value={data?.inventory.status_breakdown["3xx"] || 0} /></Col>
          <Col xs={12} sm={8} md={6} lg={4}><Statistic title="Status 404" value={data?.inventory.status_breakdown["404"] || 0} /></Col>
          <Col xs={12} sm={8} md={6} lg={4}><Statistic title="Airtable (NULL sessions)" value={data?.inventory.airtable_has_null_sessions || 0} /></Col>
          {data?.inventory.zero_brands_count !== undefined && (
            <Col xs={12} sm={8} md={6} lg={4}>
              <div 
                style={{ cursor: data.inventory.zero_brands_count > 0 ? "pointer" : "default" }}
                onClick={() => {
                  if (data.inventory.zero_brands_count > 0) {
                    fetchZeroBrandsUrls();
                  }
                }}
              >
                <Statistic 
                  title="Pages with Zero Brands" 
                  value={data.inventory.zero_brands_count || 0}
                  valueStyle={{ color: data.inventory.zero_brands_count > 0 ? "#ff4d4f" : "#52c41a" }}
                />
              </div>
            </Col>
          )}
        </Row>
      </Card>

      <Card loading={loading} title="Content Catalogue" variant="outlined">
        {data?.content_catalogue?.skipped ? (
          <Text type="secondary">
            Skipped{data.content_catalogue.skip_reason ? `: ${data.content_catalogue.skip_reason}` : ""}
          </Text>
        ) : (
          <Row gutter={[16, 16]}>
            <Col xs={12} sm={8} md={6} lg={4}>
              <Statistic
                title="Marked for refresh (A3)"
                value={data?.content_catalogue?.marked_for_refresh || 0}
              />
            </Col>
            <Col xs={12} sm={8} md={6} lg={4}>
              <Statistic
                title="C1 total URLs"
                value={data?.content_catalogue?.total_urls || 0}
                suffix={
                  <div style={{ fontSize: 12, color: "#8c8c8c", marginTop: 4 }}>
                    <div>Refresh (crawler): {data?.content_catalogue?.catalogued_refresh || 0}</div>
                    <div>New (uncatalogued): {data?.content_catalogue?.catalogued_new || 0}</div>
                  </div>
                }
              />
            </Col>
            <Col xs={12} sm={8} md={6} lg={4}>
              <Statistic
                title="C1 jobs run"
                value={data?.content_catalogue?.completed_via_batch || 0}
              />
            </Col>
          </Row>
        )}
      </Card>

      <Card loading={loading} title="Sessions Sync" variant="outlined">
        <Descriptions column={1} size="small" bordered>
          <Descriptions.Item label="Enabled Recently">
            {data?.sessions_sync_status.enabled_recently ? <Tag color="green">YES</Tag> : <Tag color="default">NO</Tag>}
          </Descriptions.Item>
          <Descriptions.Item label="Last Run">
            {data?.sessions_sync_status.last_run_at ? new Date(data.sessions_sync_status.last_run_at).toLocaleString() : "Never"}
          </Descriptions.Item>
        </Descriptions>
      </Card>

      <Card
        loading={bigqueryLoading}
        title="BigQuery (sessions sync)"
        variant="outlined"
        extra={<Button size="small" icon={<ReloadOutlined />} onClick={fetchBigqueryStatus}>Refresh</Button>}
      >
        {bigqueryStatus?.error && (
          <Text type="danger" style={{ display: "block", marginBottom: 12 }}>{bigqueryStatus.error}</Text>
        )}
        <Space direction="vertical" size={16} style={{ width: "100%" }}>
          <Descriptions column={1} size="small" bordered>
            <Descriptions.Item label="Query project (job location)">
              <Text code>{bigqueryStatus?.query_project_id ?? "—"}</Text>
            </Descriptions.Item>
            <Descriptions.Item label="Sessions source">
              <Tag color={bigqueryStatus?.sessions_source === "silver" ? "blue" : "purple"}>
                {(bigqueryStatus?.sessions_source ?? "silver").toUpperCase()}
              </Tag>
            </Descriptions.Item>
            <Descriptions.Item label="Service account">
              {bigqueryStatus?.service_account_email ? (
                <Text code style={{ fontSize: 12, wordBreak: "break-all" }}>{bigqueryStatus.service_account_email}</Text>
              ) : (
                <Text type="secondary">Not set (ADC / user credentials)</Text>
              )}
            </Descriptions.Item>
          </Descriptions>

          <Row gutter={[16, 16]}>
            <Col xs={12} sm={8} md={6}>
              <Statistic
                title="Matched in BQ (latest row)"
                value={bigqueryStatus?.session_coverage?.matched_in_bq ?? 0}
              />
            </Col>
            <Col xs={12} sm={8} md={6}>
              <div
                style={{ cursor: (bigqueryStatus?.session_coverage?.not_in_bq_na ?? 0) > 0 ? "pointer" : "default" }}
                onClick={() => {
                  if ((bigqueryStatus?.session_coverage?.not_in_bq_na ?? 0) > 0) {
                    fetchUrlsNotInBq();
                  }
                }}
              >
                <Statistic
                  title="Not in BQ (NA)"
                  value={bigqueryStatus?.session_coverage?.not_in_bq_na ?? 0}
                  valueStyle={{ color: (bigqueryStatus?.session_coverage?.not_in_bq_na ?? 0) > 0 ? "#fa8c16" : undefined }}
                />
                {(bigqueryStatus?.session_coverage?.not_in_bq_na ?? 0) > 0 && (
                  <Text type="secondary" style={{ fontSize: 12 }}>Click to list URLs</Text>
                )}
              </div>
            </Col>
            <Col xs={12} sm={8} md={6}>
              <Statistic
                title="Total Airtable-linked (latest)"
                value={bigqueryStatus?.session_coverage?.total_airtable_latest ?? 0}
              />
            </Col>
          </Row>

          <div>
            <Text strong style={{ display: "block", marginBottom: 8 }}>Datasets</Text>
            <Table
              dataSource={bigqueryStatus?.datasets || []}
              rowKey={(r) => `${r.property}-${r.dataset}-${r.table}`}
              pagination={false}
              size="small"
              bordered
              columns={[
                { title: "Property", dataIndex: "property", key: "property", width: 120 },
                { title: "Dataset", dataIndex: "dataset", key: "dataset", width: 200 },
                { title: "Table", dataIndex: "table", key: "table", width: 220 },
                { title: "Domain", dataIndex: "domain", key: "domain", width: 200 },
              ]}
            />
          </div>
          <div>
            <Text strong style={{ display: "block", marginBottom: 8 }}>Freshness (max date in table)</Text>
            <Table
              dataSource={bigqueryStatus?.last_partition_dates || []}
              rowKey="property"
              pagination={false}
              size="small"
              bordered
              columns={[
                { title: "Property", dataIndex: "property", key: "property", width: 120 },
                {
                  title: "Date column",
                  dataIndex: "date_column",
                  key: "date_column",
                  width: 140,
                  render: (col: string | undefined) => (
                    <Text code>{col || "partition_date"}</Text>
                  ),
                },
                {
                  title: "Latest date",
                  dataIndex: "last_partition_date",
                  key: "last_partition_date",
                  width: 220,
                  render: (d: string | null) => {
                    if (!d) return <Text type="secondary">—</Text>;
                    const date = new Date(d);
                    const today = new Date();
                    const daysAgo = Math.floor((today.getTime() - date.getTime()) / (1000 * 60 * 60 * 24));
                    const isStale = daysAgo > 3;
                    return (
                      <span>
                        {date.toISOString().slice(0, 10)}
                        {isStale && <Tag color="orange" style={{ marginLeft: 8 }}>{daysAgo}d ago</Tag>}
                      </span>
                    );
                  },
                },
              ]}
            />
          </div>
        </Space>
      </Card>

      <Modal
        open={urlListModal.open}
        title={`${urlListModal.title} (${urlListModal.urls.length})`}
        onCancel={() => setUrlListModal({ open: false, title: "", urls: [] })}
        footer={<Button onClick={() => setUrlListModal({ open: false, title: "", urls: [] })}>Close</Button>}
        width={900}
      >
        <div style={{ maxHeight: "60vh", overflow: "auto" }}>
          {urlListModal.urls.map((url, i) => (
            <div
              key={`${url}-${i}`}
              style={{
                background: "#f3f4f6",
                borderRadius: 6,
                padding: "8px 10px",
                marginBottom: 8,
                fontSize: 12,
                wordBreak: "break-all",
              }}
            >
              <a href={url} target="_blank" rel="noreferrer">{url}</a>
            </div>
          ))}
        </div>
      </Modal>

      <Modal
        open={statsModal.open}
        title={`Stats - ${formatTaskName(statsModal.taskName)}`}
        onCancel={() => setStatsModal({ open: false, taskName: "", stats: null })}
        footer={<Button onClick={() => setStatsModal({ open: false, taskName: "", stats: null })}>Close</Button>}
        width={1200}
      >
        <div style={{ maxHeight: "70vh", overflow: "auto", padding: "8px 0" }}>
          {renderStatsModalContent()}
        </div>
      </Modal>

      <Modal
        open={naBqModal.open}
        title={`URLs not in BigQuery aggregate — NA (${naBqModal.data?.total ?? "…"})`}
        onCancel={() => setNaBqModal({ open: false, loading: false, data: null })}
        footer={<Button onClick={() => setNaBqModal({ open: false, loading: false, data: null })}>Close</Button>}
        width={1100}
      >
        <Text type="secondary" style={{ display: "block", marginBottom: 12 }}>
          Latest inventory row per page with Airtable ID where <Text code>sessions</Text> is NULL (path not matched in the last sync aggregate — not the same as 0 sessions).
        </Text>
        {naBqModal.loading ? (
          <div style={{ textAlign: "center", padding: "40px 0" }}>
            <Text type="secondary">Loading…</Text>
          </div>
        ) : naBqModal.data ? (
          <Table
            rowKey="page_id"
            dataSource={naBqModal.data.urls}
            pagination={{ pageSize: 50, showSizeChanger: true, showTotal: (t) => `Total ${t} URLs` }}
            size="small"
            scroll={{ x: true, y: "60vh" }}
            columns={[
              {
                title: "URL",
                dataIndex: "url",
                key: "url",
                width: 420,
                render: (url: string) => (
                  <a href={url} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>
                    {url}
                  </a>
                ),
              },
              {
                title: "Page ID",
                dataIndex: "page_id",
                key: "page_id",
                width: 140,
                render: (id: string) => <Text code style={{ fontSize: 11 }}>{id}</Text>,
              },
              {
                title: "Page status",
                dataIndex: "page_status",
                key: "page_status",
                width: 100,
                render: (s: string | null) => {
                  if (!s) return "—";
                  const color = s === "Active" ? "green" : s === "Paused" ? "orange" : "default";
                  return <Tag color={color}>{s}</Tag>;
                },
              },
              {
                title: "HTTP",
                dataIndex: "status_code",
                key: "status_code",
                width: 80,
                align: "center",
                render: (c: number) => <Tag>{c}</Tag>,
              },
              {
                title: "",
                key: "view",
                width: 90,
                align: "center",
                render: (_: unknown, record: UrlNotInBqRow) => (
                  <Link href={`/page/${record.page_id}`} target="_blank">
                    <Button size="small" type="primary" ghost shape="round">View</Button>
                  </Link>
                ),
              },
            ]}
          />
        ) : null}
      </Modal>

      <Modal
        open={zeroBrandsModal.open}
        title={`Pages with Zero Brands (${zeroBrandsModal.data?.total || 0})`}
        onCancel={() => setZeroBrandsModal({ open: false, loading: false, data: null, statusFilter: null })}
        footer={<Button onClick={() => setZeroBrandsModal({ open: false, loading: false, data: null, statusFilter: null })}>Close</Button>}
        width={1200}
      >
        <div style={{ marginBottom: 16 }}>
          <Space>
            <Text strong>Filter by Status:</Text>
            <Button 
              type={zeroBrandsModal.statusFilter === null ? "primary" : "default"}
              onClick={() => fetchZeroBrandsUrls(null)}
              size="small"
            >
              All
            </Button>
            <Button 
              type={zeroBrandsModal.statusFilter === 200 ? "primary" : "default"}
              onClick={() => fetchZeroBrandsUrls(200)}
              size="small"
            >
              200
            </Button>
            <Button 
              type={zeroBrandsModal.statusFilter === 404 ? "primary" : "default"}
              onClick={() => fetchZeroBrandsUrls(404)}
              size="small"
            >
              404
            </Button>
          </Space>
        </div>
        {zeroBrandsModal.loading ? (
          <div style={{ textAlign: "center", padding: "40px 0" }}>
            <Text type="secondary">Loading...</Text>
          </div>
        ) : zeroBrandsModal.data ? (
          <Table
            rowKey="page_id"
            dataSource={zeroBrandsModal.data.urls}
            pagination={{ pageSize: 50, showSizeChanger: true, showTotal: (total) => `Total ${total} pages` }}
            size="small"
            scroll={{ x: true, y: "60vh" }}
            columns={[
              {
                title: "URL",
                dataIndex: "url",
                key: "url",
                width: 400,
                render: (url: string, record: ZeroBrandsUrl) => (
                  <a href={url} target="_blank" rel="noreferrer" style={{ wordBreak: "break-all", whiteSpace: "normal" }}>
                    {url}
                  </a>
                ),
              },
              {
                title: "Page ID",
                dataIndex: "page_id",
                key: "page_id",
                width: 150,
                render: (pageId: string) => (
                  <Text code style={{ fontSize: 11 }}>
                    {pageId}
                  </Text>
                ),
              },
              {
                title: "First Seen",
                dataIndex: "first_seen",
                key: "first_seen",
                width: 120,
                render: (date: string | null) => (date ? new Date(date).toLocaleDateString() : "-"),
                sorter: (a: ZeroBrandsUrl, b: ZeroBrandsUrl) => {
                  if (!a.first_seen && !b.first_seen) return 0;
                  if (!a.first_seen) return 1;
                  if (!b.first_seen) return -1;
                  return new Date(a.first_seen).getTime() - new Date(b.first_seen).getTime();
                },
              },
              {
                title: "Last Seen",
                dataIndex: "last_seen",
                key: "last_seen",
                width: 120,
                render: (date: string | null) => (date ? new Date(date).toLocaleDateString() : "-"),
                sorter: (a: ZeroBrandsUrl, b: ZeroBrandsUrl) => {
                  if (!a.last_seen && !b.last_seen) return 0;
                  if (!a.last_seen) return 1;
                  if (!b.last_seen) return -1;
                  return new Date(a.last_seen).getTime() - new Date(b.last_seen).getTime();
                },
                defaultSortOrder: "descend" as const,
              },
              {
                title: "Category",
                dataIndex: "primary_category",
                key: "primary_category",
                width: 150,
                render: (cat: string | null) => cat || "-",
              },
              {
                title: "Vertical",
                dataIndex: "vertical",
                key: "vertical",
                width: 120,
                render: (vert: string | null) => vert || "-",
              },
              {
                title: "Status Code",
                dataIndex: "status_code",
                key: "status_code",
                width: 110,
                align: "center",
                render: (code: number) => {
                  const color = code === 200 ? "green" : code === 404 ? "red" : "default";
                  return <Tag color={color}>{code}</Tag>;
                },
                filters: [
                  { text: "200", value: 200 },
                  { text: "404", value: 404 },
                ],
                onFilter: (value: any, record: ZeroBrandsUrl) => record.status_code === value,
              },
              {
                title: "Page Status",
                dataIndex: "page_status",
                key: "page_status",
                width: 100,
                render: (status: string | null) => {
                  if (!status) return <Tag>-</Tag>;
                  const color = status === "Active" ? "green" : status === "Paused" ? "orange" : "default";
                  return <Tag color={color}>{status}</Tag>;
                },
              },
              {
                title: "",
                key: "view",
                width: 90,
                align: "center",
                render: (_: any, record: ZeroBrandsUrl) => (
                  <Link href={`/page/${record.page_id}`} target="_blank">
                    <Button size="small" type="primary" ghost shape="round">View</Button>
                  </Link>
                ),
              },
            ]}
          />
        ) : (
          <div style={{ textAlign: "center", padding: "40px 0" }}>
            <Text type="secondary">No data available</Text>
          </div>
        )}
      </Modal>
    </Space>
    </div>
  );
}


